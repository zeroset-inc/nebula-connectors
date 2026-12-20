package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// toServer sends each request to a local server over HTTP and keeps the
// provider host in the Host header, so a handler can tell providers apart.
type toServer struct{ server *url.URL }

func (t toServer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Host = r.URL.Host
	r.URL.Scheme, r.URL.Host = t.server.Scheme, t.server.Host
	return http.DefaultTransport.RoundTrip(r)
}

type answer func(*http.Request) (*http.Response, error)

func (f answer) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func exchangePlan(kind string, limit int64, redirects ...string) Plan {
	return Plan{Method: "GET", URL: &url.URL{Scheme: "https", Host: "api.example.com", Path: "/item"}, Headers: http.Header{},
		Credential: "bearer", MaxResponseBytes: limit, Text: kind == "text", File: kind == "file", RedirectHosts: redirects}
}

func send(t *testing.T, plan Plan, handler http.HandlerFunc) Exchange {
	t.Helper()
	server := httptest.NewServer(handler)
	defer server.Close()
	target, _ := url.Parse(server.URL)
	client := &http.Client{Transport: toServer{target}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return Send(context.Background(), client, plan, "", "token")
}

func reply(status int, body string, headers ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i+1 < len(headers); i += 2 {
			w.Header().Set(headers[i], headers[i+1])
		}
		w.WriteHeader(status)
		w.Write([]byte(body))
	}
}

func TestSendClassifiesProviderAnswers(t *testing.T) {
	googleError := func(reason string) string { return `{"error":{"errors":[{"reason":"` + reason + `"}]}}` }
	for name, c := range map[string]struct {
		kind              string
		limit             int64
		handler           http.HandlerFunc
		state, failure    string
		status            int
		providerError     string
		retryable         bool
		retryAfterSeconds int64
	}{
		"Slack error in a 200 reply":     {"json", 64, reply(200, `{"ok":false,"error":"not_in_channel"}`), "complete", "", 200, "not_in_channel", false, 0},
		"Google rate limit":              {"json", 128, reply(403, googleError("rateLimitExceeded")), "failed", "provider_rejected", 403, "rate_limit_exceeded", true, 0},
		"Google per-user rate limit":     {"json", 128, reply(403, googleError("userRateLimitExceeded")), "failed", "provider_rejected", 403, "user_rate_limit_exceeded", true, 0},
		"Google daily limit":             {"json", 128, reply(403, googleError("dailyLimitExceeded")), "failed", "provider_rejected", 403, "daily_limit_exceeded", false, 0},
		"throttled with a delay":         {"json", 64, reply(429, `{}`, "Retry-After", "7"), "failed", "provider_rejected", 429, "", true, 7},
		"unavailable without a delay":    {"json", 64, reply(503, `{}`), "failed", "provider_rejected", 503, "", true, 60},
		"delay over a day":               {"json", 64, reply(429, `{}`, "Retry-After", "999999"), "failed", "provider_rejected", 429, "", true, 86400},
		"server error":                   {"json", 64, reply(500, `{}`), "failed", "provider_rejected", 500, "", true, 0},
		"reply over the limit":           {"json", 4, reply(200, `"12345"`), "failed", "response_limit", 200, "", false, 0},
		"invalid JSON":                   {"json", 64, reply(200, `{`), "failed", "invalid_response", 200, "", false, 0},
		"invalid text":                   {"text", 64, reply(200, "\xff"), "failed", "invalid_response", 200, "", false, 0},
		"text page shaped like an error": {"text", 64, reply(200, `{"ok":false,"error":"x"}`), "complete", "", 200, "", false, 0},
		"file shaped like an error":      {"file", 64, reply(200, `{"ok":false,"error":"x"}`), "complete", "", 200, "", false, 0},
		"file refused":                   {"file", 64, reply(404, `{"ok":false,"error":"not_found"}`), "failed", "provider_rejected", 404, "not_found", false, 0},
		"redirect without allowed hosts": {"file", 64, reply(302, "", "Location", "https://dl.example.net/f"), "failed", "redirect_not_permitted", 302, "", false, 0},
	} {
		t.Run(name, func(t *testing.T) {
			got := send(t, exchangePlan(c.kind, c.limit), c.handler)
			if got.State != c.state || got.Failure != c.failure || got.Status != c.status || got.ProviderError != c.providerError ||
				got.Retryable() != c.retryable || got.RetryAfterSeconds() != c.retryAfterSeconds {
				t.Fatalf("got %s/%s status %d error %q, retryable %v after %d s",
					got.State, got.Failure, got.Status, got.ProviderError, got.Retryable(), got.RetryAfterSeconds())
			}
		})
	}
}

func TestSendReturnsTheBodyItsDigestAndRequestID(t *testing.T) {
	got := send(t, exchangePlan("json", 64), reply(200, `{"a": 1}`, "X-Request-Id", "req-1"))
	if got.State != "complete" || got.Failure != "" || string(got.Body) != `{"a": 1}` || got.SHA256 != digestOf(`{"a": 1}`) || got.RequestID != "req-1" {
		t.Fatalf("got %s/%s %q %s %q", got.State, got.Failure, got.Body, got.SHA256, got.RequestID)
	}
}

func TestSendFollowsAnAllowedRedirectWithoutTheCredential(t *testing.T) {
	var seen []string
	handler := func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Host+" auth="+r.Header.Get("Authorization"))
		if r.Host == "api.example.com" {
			w.Header().Set("Location", r.URL.Query().Get("to"))
			w.WriteHeader(302)
			return
		}
		w.Write([]byte("file"))
	}
	plan := exchangePlan("file", 64, "*.example.net")
	for target, want := range map[string][2]string{
		"https://dl.example.net/f": {"complete/ file", "api.example.com auth=Bearer token,dl.example.net auth="},
		"https://dl.example.org/f": {"failed/redirect_not_permitted ", "api.example.com auth=Bearer token"},
		"http://dl.example.net/f":  {"failed/redirect_not_permitted ", "api.example.com auth=Bearer token"},
	} {
		seen = nil
		plan.URL.RawQuery = url.Values{"to": {target}}.Encode()
		got := send(t, plan, handler)
		if outcome := got.State + "/" + got.Failure + " " + string(got.Body); outcome != want[0] || strings.Join(seen, ",") != want[1] {
			t.Fatalf("%s: got %q, requests %q", target, outcome, seen)
		}
	}
}

func TestSendReportsALostAnswerAsUncertain(t *testing.T) {
	truncated := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "10")
		w.Write([]byte(`{"a"`))
	}
	if got := send(t, exchangePlan("json", 64), truncated); got.State != "uncertain" || got.Failure != "response_incomplete" || !got.Retryable() {
		t.Fatalf("got %+v", got)
	}
	unreachable := &http.Client{Transport: answer(func(*http.Request) (*http.Response, error) { return nil, errors.New("connection reset") })}
	got := Send(context.Background(), unreachable, exchangePlan("json", 64), "", "token")
	if got.State != "uncertain" || got.Failure != "transport_failed" || !got.Retryable() {
		t.Fatalf("got %+v", got)
	}
}

func TestSendReadsAFileOnlyWithinItsDeclaredLength(t *testing.T) {
	file := func(declared int64, body io.ReadCloser) *http.Client {
		return &http.Client{Transport: answer(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: http.Header{}, ContentLength: declared, Body: body}, nil
		})}
	}
	plan := exchangePlan("file", 8)
	if got := Send(context.Background(), file(9, unreadBody{t}), plan, "", "token"); got.State != "failed" || got.Failure != "response_limit" || got.Retryable() {
		t.Fatalf("declared over the limit: %+v", got)
	}
	got := Send(context.Background(), file(8, io.NopCloser(strings.NewReader("1234"))), plan, "", "token")
	if got.State != "uncertain" || got.Failure != "response_incomplete" || string(got.Body) != "1234" || got.SHA256 != digestOf("1234") {
		t.Fatalf("shorter than declared: %+v", got)
	}
}

type unreadBody struct{ t *testing.T }

func (b unreadBody) Read([]byte) (int, error) {
	b.t.Error("a file declared over its limit was read")
	return 0, io.EOF
}

func (unreadBody) Close() error { return nil }

func TestProviderErrorCodeNeedsAFailedSlackReplyOrAValidGoogleReason(t *testing.T) {
	for body, want := range map[string]string{
		`{"ok":false,"error":"not_in_channel"}`:           "not_in_channel",
		`{"ok":true,"error":"not_in_channel"}`:            "",
		`{"error":"not_in_channel"}`:                      "",
		`{"ok":false,"error":"Not In Channel"}`:           "",
		`{"error":{"errors":[{"reason":"bad reason!"}]}}`: "",
	} {
		if got := providerErrorCode([]byte(body)); got != want {
			t.Errorf("%s: %q, want %q", body, got, want)
		}
	}
}

func TestRetryAfterDateCountsFromNowOrFallsBackToAMinute(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	for value, want := range map[string]time.Duration{
		now.Add(30 * time.Second).Format(http.TimeFormat): 30 * time.Second,
		now.Add(-time.Second).Format(http.TimeFormat):     time.Minute,
	} {
		response := &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {value}}}
		if got := RetryAfter(response, now); got != want {
			t.Fatalf("Retry-After %q: got %v, want %v", value, got, want)
		}
	}
}

func TestIssuedCursorComesFromACompletedListingAndIsHeldOnlyWhenStorable(t *testing.T) {
	listing := Plan{Cursor: &ListingCursor{Reply: "cursor"}}
	exact, long := strings.Repeat("c", MaxHeldCursorBytes), strings.Repeat("c", MaxHeldCursorBytes+1)
	for body, want := range map[string][2]string{
		`{"cursor":"c1"}`:            {digestOf("c1"), "c1"},
		`{"cursor":"` + exact + `"}`: {digestOf(exact), exact},
		`{"cursor":"` + long + `"}`:  {digestOf(long), ""},
		`{"cursor":7}`:               {"", ""},
		`{"next":"c1"}`:              {"", ""},
	} {
		if digest, held := (Exchange{State: "complete", Body: []byte(body)}).IssuedCursor(listing); digest != want[0] || held != want[1] {
			t.Fatalf("%.40s: got %q %.40q", body, digest, held)
		}
	}
	if digest, _ := (Exchange{State: "failed", Body: []byte(`{"cursor":"c1"}`)}).IssuedCursor(listing); digest != "" {
		t.Fatalf("a failed listing issued cursor %s", digest)
	}
}

func digestOf(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
