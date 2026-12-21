package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// MaxHeldCursorBytes is the longest issued cursor the service holds, so that a
// later request may name it by its SHA-256 alone.
const MaxHeldCursorBytes = 4096

// Exchange is the outcome of one provider request. State is "complete",
// "failed" or "uncertain"; uncertain means the provider may have acted on a
// request whose answer was lost. Body is what the provider sent, read within
// the plan's limit.
type Exchange struct {
	State         string
	Failure       string
	Status        int
	Body          []byte
	SHA256        string
	RequestID     string
	RetryAfter    time.Duration
	ProviderError string
}

// Send requests plan, with token as the bearer when the plan names one and
// heldCursor when the plan presents a cursor by reference, and classifies the
// provider's answer. It follows a redirect, such as a pre-authorized download
// URL, only to hosts the plan allows and without the token. The client must not
// follow redirects itself. [NewProviderClient] enforces this policy.
func Send(ctx context.Context, client *http.Client, plan Plan, heldCursor, token string) Exchange {
	request, err := plan.newRequest(ctx, heldCursor)
	if err != nil {
		return Exchange{State: "failed", Failure: "request_invalid"}
	}
	if plan.Credential == "bearer" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := client.Do(request)
	if err == nil && len(plan.RedirectHosts) > 0 && response.StatusCode >= 300 && response.StatusCode < 400 {
		response, err = followRedirect(ctx, client, response, plan.RedirectHosts)
		if errors.Is(err, ErrDestination) {
			return Exchange{State: "failed", Failure: "redirect_not_permitted"}
		}
	}
	if err != nil {
		return Exchange{State: "uncertain", Failure: "transport_failed"}
	}
	defer response.Body.Close()
	body, overLimit, err := readResponse(response, plan)
	digest := sha256.Sum256(body)
	exchange := Exchange{State: "complete", Status: response.StatusCode, Body: body, SHA256: hex.EncodeToString(digest[:]),
		RequestID: ProviderRequestID(response.Header), RetryAfter: RetryAfter(response, time.Now())}
	switch {
	case err != nil:
		exchange.State, exchange.Failure = "uncertain", "response_incomplete"
	case overLimit:
		exchange.State, exchange.Failure = "failed", "response_limit"
	case response.StatusCode >= 300 && response.StatusCode < 400:
		exchange.State, exchange.Failure = "failed", "redirect_not_permitted"
	case response.StatusCode >= 400:
		exchange.State, exchange.Failure = "failed", "provider_rejected"
	case plan.Text && !utf8.Valid(body), !plan.Text && !plan.File && !json.Valid(body):
		exchange.State, exchange.Failure = "failed", "invalid_response"
	}
	if !plan.File && !plan.Text || response.StatusCode >= 400 {
		exchange.ProviderError = providerErrorCode(body)
	}
	return exchange
}

// Retryable reports whether a runner may retry a request that ended this way.
// Google answers its rate limits with 403 and asks clients to retry with
// exponential backoff. Its daily limit, also a 403, does not lift within a run.
func (e Exchange) Retryable() bool {
	return e.State == "uncertain" || e.Status == http.StatusTooManyRequests || e.Status >= 500 ||
		e.ProviderError == "rate_limit_exceeded" || e.ProviderError == "user_rate_limit_exceeded"
}

// RetryAfterSeconds rounds the provider's requested delay up to whole seconds.
func (e Exchange) RetryAfterSeconds() int64 {
	return int64((e.RetryAfter + time.Second - 1) / time.Second)
}

// FailureReply contains the fields a connector may see after a failed exchange.
type FailureReply struct {
	AttemptID         string `json:"attempt_id,omitempty"`
	ProviderStatus    int    `json:"provider_status"`
	Code              string `json:"code"`
	Retryable         bool   `json:"retryable"`
	RetryAfterSeconds int64  `json:"retry_after_seconds"`
}

// FailureReply omits the provider's error details and response body.
// Pass an empty attemptID for a capture so replay can supply its own ID.
func (e Exchange) FailureReply(attemptID string) FailureReply {
	return FailureReply{
		AttemptID: attemptID, ProviderStatus: e.Status, Code: e.Failure,
		Retryable: e.Retryable(), RetryAfterSeconds: e.RetryAfterSeconds(),
	}
}

// HTTPStatus preserves a provider 429. Other failures return 502, including
// retryable ones.
func (f FailureReply) HTTPStatus() int {
	if f.ProviderStatus == http.StatusTooManyRequests {
		return http.StatusTooManyRequests
	}
	return http.StatusBadGateway
}

// SetRetryAfter applies a one-second minimum to the header for retryable
// failures. The body retains the original delay.
func (f FailureReply) SetRetryAfter(header http.Header) {
	if f.Retryable {
		header.Set("Retry-After", strconv.FormatInt(max(1, f.RetryAfterSeconds), 10))
	}
}

// ProviderRequestID returns the provider's identifier for a request, from the
// first header that carries a usable one.
func ProviderRequestID(headers http.Header) string {
	for _, key := range []string{"X-Request-Id", "Request-Id", "X-Slack-Req-Id", "X-Goog-Request-Id"} {
		v := headers.Get(key)
		if v != "" && len(v) <= 256 && !strings.ContainsAny(v, "\r\n") {
			return v
		}
	}
	return ""
}

// RetryAfter returns how long a provider that answered 429 or 503 asks the
// caller to wait: at most a day, and a minute when it names no valid delay.
func RetryAfter(response *http.Response, now time.Time) time.Duration {
	if response.StatusCode != http.StatusTooManyRequests && response.StatusCode != http.StatusServiceUnavailable {
		return 0
	}
	value := response.Header.Get("Retry-After")
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 {
		return time.Duration(min(seconds, 86400)) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil && at.After(now) {
		return min(at.Sub(now), 24*time.Hour)
	}
	return time.Minute
}

// IssuedCursor returns the SHA-256 of the cursor a completed listing's reply
// issued and, when the service can hold it, the cursor itself.
func (e Exchange) IssuedCursor(plan Plan) (digest, held string) {
	if plan.Cursor == nil || e.State != "complete" {
		return "", ""
	}
	return issuedCursor(e.Body, plan.Cursor.Reply)
}

func issuedCursor(body []byte, field string) (digest, held string) {
	var reply map[string]json.RawMessage
	var cursor string
	if json.Unmarshal(body, &reply) != nil || json.Unmarshal(reply[field], &cursor) != nil || cursor == "" {
		return "", ""
	}
	sum := sha256.Sum256([]byte(cursor))
	if len(cursor) <= MaxHeldCursorBytes {
		held = cursor
	}
	return hex.EncodeToString(sum[:]), held
}

// ValidProviderErrorCode reports whether code is a provider error code the
// service records: lowercase letters, digits and underscores, at most 64 bytes.
func ValidProviderErrorCode(code string) bool {
	if code == "" || len(code) > 64 {
		return false
	}
	for _, c := range code {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

func providerErrorCode(body []byte) string {
	var slack struct {
		OK    *bool  `json:"ok"`
		Error string `json:"error"`
	}
	if json.Unmarshal(body, &slack) == nil && slack.OK != nil && !*slack.OK && ValidProviderErrorCode(slack.Error) {
		return slack.Error
	}
	var google struct {
		Error struct {
			Errors []struct {
				Reason string `json:"reason"`
			} `json:"errors"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &google) != nil || len(google.Error.Errors) == 0 {
		return ""
	}
	var code strings.Builder
	for i, r := range google.Error.Errors[0].Reason {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				code.WriteByte('_')
			}
			r += 'a' - 'A'
		}
		code.WriteRune(r)
	}
	if !ValidProviderErrorCode(code.String()) {
		return ""
	}
	return code.String()
}
