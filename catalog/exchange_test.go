package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

func exchangePlan(kind string, limit int64, redirects ...string) Plan {
	return Plan{Method: "GET", URL: &url.URL{Scheme: "https", Host: "api.example.com", Path: "/item"}, Headers: http.Header{},
		MaxResponseBytes: limit, Text: kind == "text", File: kind == "file", RedirectHosts: redirects}
}

func send(t *testing.T, plan Plan, handler http.HandlerFunc) Exchange {
	t.Helper()
	server := httptest.NewServer(handler)
	defer server.Close()
	target, _ := url.Parse(server.URL)
	client := &http.Client{Transport: toServer{target}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	request, err := plan.NewRequest(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer token")
	return Send(context.Background(), client, request, plan)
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
		"JSON reply":                     {"json", 64, reply(200, `{"a":1}`), "complete", "", 200, "", false, 0},
		"Slack error in a 200 reply":     {"json", 64, reply(200, `{"ok":false,"error":"ratelimited"}`), "complete", "", 200, "ratelimited", false, 0},
		"Google rate limit":              {"json", 128, reply(403, googleError("rateLimitExceeded")), "failed", "provider_rejected", 403, "rate_limit_exceeded", true, 0},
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
				t.Fatalf("got %+v, retryable %v after %d s", got, got.Retryable(), got.RetryAfterSeconds())
			}
		})
	}
}

func TestSendReturnsTheBodyItsDigestAndRequestID(t *testing.T) {
	got := send(t, exchangePlan("json", 64), reply(200, `{"a": 1}`, "X-Request-Id", "req-1"))
	digest := sha256.Sum256([]byte(`{"a": 1}`))
	if string(got.Body) != `{"a": 1}` || got.SHA256 != hex.EncodeToString(digest[:]) || got.RequestID != "req-1" {
		t.Fatalf("got %+v", got)
	}
}

func TestSendFollowsAnAllowedRedirectWithoutTheCredential(t *testing.T) {
	var download []string
	handler := func(w http.ResponseWriter, r *http.Request) {
		switch r.Host {
		case "api.example.com":
			w.Header().Set("Location", "https://"+r.URL.Query().Get("to")+"/f")
			w.WriteHeader(302)
		default:
			download = append(download, r.Host+" "+r.Header.Get("Authorization"))
			w.Write([]byte("file"))
		}
	}
	plan := exchangePlan("file", 64, "*.example.net")
	plan.URL.RawQuery = "to=dl.example.net"
	if got := send(t, plan, handler); got.State != "complete" || string(got.Body) != "file" {
		t.Fatalf("got %+v", got)
	}
	plan.URL.RawQuery = "to=dl.example.org"
	if got := send(t, plan, handler); got.State != "failed" || got.Failure != "redirect_not_permitted" || got.Status != 0 {
		t.Fatalf("got %+v", got)
	}
	if strings.Join(download, ",") != "dl.example.net " {
		t.Fatalf("redirect targets received %q", download)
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
	server := httptest.NewServer(reply(200, `{}`))
	target, _ := url.Parse(server.URL)
	server.Close()
	plan := exchangePlan("json", 64)
	request, _ := plan.NewRequest(context.Background(), "")
	got := Send(context.Background(), &http.Client{Transport: toServer{target}}, request, plan)
	if got.State != "uncertain" || got.Failure != "transport_failed" || !got.Retryable() {
		t.Fatalf("got %+v", got)
	}
}

func TestProviderErrorCodesIncludeGoogleReasons(t *testing.T) {
	for body, want := range map[string]string{
		`{"ok":false,"error":"missing_scope"}`:                                   "missing_scope",
		`{"error":{"code":403,"errors":[{"reason":"rateLimitExceeded"}]}}`:       "rate_limit_exceeded",
		`{"error":{"code":403,"errors":[{"reason":"insufficientPermissions"}]}}`: "insufficient_permissions",
		`{"ok":true}`:               "",
		`{"error":"not an object"}`: "",
		`{"error":{"errors":[{"reason":"bad reason!"}]}}`: "",
	} {
		if got := providerErrorCode([]byte(body)); got != want {
			t.Errorf("%s: %q, want %q", body, got, want)
		}
	}
}

func TestRetryAfterAcceptsAFutureDate(t *testing.T) {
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

func TestIssuedCursorHoldsOnlyCursorsTheServiceCanStore(t *testing.T) {
	long := strings.Repeat("c", MaxHeldCursorBytes+1)
	for body, want := range map[string][2]string{
		`{"cursor":"c1"}`:           {digestOf("c1"), "c1"},
		`{"cursor":"` + long + `"}`: {digestOf(long), ""},
		`{"cursor":7}`:              {"", ""},
		`{"next":"c1"}`:             {"", ""},
	} {
		if digest, held := IssuedCursor([]byte(body), "cursor"); digest != want[0] || held != want[1] {
			t.Fatalf("%.40s: got %q %q", body, digest, held)
		}
	}
}

func digestOf(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
