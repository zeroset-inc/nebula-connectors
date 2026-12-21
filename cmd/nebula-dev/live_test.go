package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zeroset-inc/nebula-connectors/catalog"
	"github.com/zeroset-inc/nebula-connectors/scope"
)

// liveService sends live provider requests to handler, which stands in for
// every host in the provider's catalog.
func liveService(t *testing.T, provider string, containers []string, handler http.HandlerFunc) *service {
	t.Helper()
	t.Chdir("../..")
	c, err := load(provider)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("NEBULA_DEV_PROVIDER_URL", server.URL)
	s := &service{bearer: "local", started: true, live: true, catalog: c, cursors: map[string]issuedCursor{}, filter: scope.Filter{Containers: containers}}
	if err := s.goLive(json.NewDecoder(strings.NewReader(`{"access_token":"token"}`))); err != nil {
		t.Fatal(err)
	}
	return s
}

func request(s *service, operation, arguments string) *httptest.ResponseRecorder {
	return post(s, "local", "application/json", "requests", `{"fence":1,"id":"a","operation":"`+operation+`","arguments":`+arguments+`}`)
}

// replay answers the request again from the service's capture, as a fixture
// saved from it would.
func replay(t *testing.T, s *service, operation, arguments string) *httptest.ResponseRecorder {
	t.Helper()
	data, err := json.Marshal(s.capture)
	if err != nil {
		t.Fatal(err)
	}
	var fixture scenario
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(&fixture); err != nil {
		t.Fatal(err)
	}
	return request(&service{bearer: "local", started: true, catalog: s.catalog, scenario: fixture}, operation, arguments)
}

func TestLiveRequestSendsTheTokenAndCapturesTheReply(t *testing.T) {
	var seen string
	s := liveService(t, "github", []string{"acme/web"}, func(w http.ResponseWriter, r *http.Request) {
		seen = r.Host + " " + r.Header.Get("Authorization")
		w.Write([]byte(`{"id": 123}`))
	})
	live := request(s, "user.get", `{}`)
	if live.Code != 200 || !strings.Contains(live.Body.String(), `"body":{"id":123}`) || seen != "api.github.com Bearer token" {
		t.Fatalf("%d %s, provider saw %q", live.Code, live.Body, seen)
	}
	want := []step{{Operation: "user.get", Arguments: object{}, Reply: object{"id": json.Number("123")}}}
	if !reflect.DeepEqual(s.capture.Steps, want) {
		t.Fatalf("capture %v", s.capture.Steps)
	}
	if again := replay(t, s, "user.get", `{}`); again.Body.String() != live.Body.String() {
		t.Fatalf("replay %s, live %s", again.Body, live.Body)
	}
}

func TestLiveProviderErrorIsAnsweredAsTheHostedServiceAndCaptured(t *testing.T) {
	for name, tc := range map[string]struct {
		providerStatus, status int
		seconds                int
		retryAfter             string
	}{
		"throttled":          {429, 429, 3, "3"},
		"no suggested delay": {500, 502, 0, "1"},
	} {
		t.Run(name, func(t *testing.T) {
			s := liveService(t, "github", []string{"acme/web"}, func(w http.ResponseWriter, r *http.Request) {
				if tc.seconds > 0 {
					w.Header().Set("Retry-After", fmt.Sprint(tc.seconds))
				}
				w.WriteHeader(tc.providerStatus)
			})
			live := request(s, "user.get", `{}`)
			want := object{"attempt_id": "a", "code": "provider_rejected", "provider_status": float64(tc.providerStatus),
				"retry_after_seconds": float64(tc.seconds), "retryable": true}
			for source, answer := range map[string]*httptest.ResponseRecorder{
				"live": live, "replay": replay(t, s, "user.get", `{}`),
			} {
				var body object
				if err := json.Unmarshal(answer.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if answer.Code != tc.status || answer.Header().Get("Retry-After") != tc.retryAfter || !reflect.DeepEqual(body, want) {
					t.Errorf("%s: %d Retry-After %q %s", source, answer.Code, answer.Header().Get("Retry-After"), answer.Body)
				}
			}
		})
	}
}

func TestReplayUsesTheCurrentAttemptAndDefaultsMissingRetryFields(t *testing.T) {
	s := githubService(t)
	s.Steps = []step{{Operation: "user.get", Arguments: object{}, Reply: object{
		"attempt_id": "old", "provider_status": json.Number("404"), "code": "provider_rejected",
	}}}
	w := request(s, "user.get", `{}`)
	var body object
	want := object{"attempt_id": "a", "provider_status": float64(404), "code": "provider_rejected", "retryable": false, "retry_after_seconds": float64(0)}
	if json.Unmarshal(w.Body.Bytes(), &body) != nil || !reflect.DeepEqual(body, want) || w.Code != 502 || w.Header().Get("Retry-After") != "" {
		t.Fatalf("%d %v %s", w.Code, w.Header(), w.Body)
	}
}

func TestLiveChangeFeedPresentsOnlyACursorTheHarnessIssued(t *testing.T) {
	var bodies []string
	s := liveService(t, "dropbox", []string{"id:F1"}, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		fmt.Fprintf(w, `{"entries":[],"cursor":"c%d","has_more":false}`, len(bodies))
	})
	if listed := request(s, "files.list_folder", `{"folder":"id:F1"}`); listed.Code != 200 {
		t.Fatalf("list %d %s", listed.Code, listed.Body)
	}
	s.cursors[digest([]byte("unselected"))] = issuedCursor{Container: "id:F2", Cursor: "unselected"}
	byReference := func(cursor string) int {
		return request(s, "files.list_folder_changes_by_reference", `{"folder":"id:F1","cursor_sha256":"`+digest([]byte(cursor))+`"}`).Code
	}
	for name, code := range map[string]int{
		"continuing an unissued cursor":           request(s, "files.list_folder_continue", `{"cursor":"unissued"}`).Code,
		"continuing an unselected folder":         request(s, "files.list_folder_continue", `{"cursor":"unselected"}`).Code,
		"naming an unissued cursor by its digest": byReference("unissued"),
	} {
		if code != 400 {
			t.Errorf("%s: %d", name, code)
		}
	}
	if len(bodies) != 1 {
		t.Fatalf("refused cursors reached the provider: %q", bodies)
	}
	if changes := byReference("c1"); changes != 200 || len(bodies) != 2 || !strings.Contains(bodies[1], `"cursor":"c1"`) {
		t.Fatalf("changes %d, provider received %q", changes, bodies)
	}
	if next := s.cursors[digest([]byte("c2"))]; next != (issuedCursor{Container: "id:F1", Cursor: "c2"}) {
		t.Fatalf("next cursor %+v", next)
	}
}

func TestLiveReplyAfterTheConnectorLeftIsNotCaptured(t *testing.T) {
	connector, leave := context.WithCancel(context.Background())
	reached := false
	s := liveService(t, "github", []string{"acme/web"}, func(w http.ResponseWriter, r *http.Request) {
		reached = true
		leave()
		w.Write([]byte(`{"id":1}`))
	})
	r := httptest.NewRequestWithContext(connector, "POST", runPath+"requests",
		strings.NewReader(`{"fence":1,"id":"a","operation":"user.get","arguments":{}}`))
	r.Header.Set("Authorization", "Bearer local")
	r.Header.Set("Content-Type", "application/json")
	s.ServeHTTP(httptest.NewRecorder(), r)
	if !reached || len(s.capture.Steps) != 0 {
		t.Fatalf("provider reached %v, captured %v", reached, s.capture.Steps)
	}
}

func TestLiveDownloadAndEligibilityCheckAreCaptured(t *testing.T) {
	s := liveService(t, "onedrive", []string{"F1"}, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("file body"))
	})
	if check := post(s, "local", "application/json", "source-eligibility", `{"fence":1,"filename":"a.pdf","size_bytes":9}`); check.Code != 200 {
		t.Fatalf("eligibility %d %s", check.Code, check.Body)
	}
	download := post(s, "local", "application/json", "transfers", `{"fence":1,"id":"a","operation":"items.original",
		"arguments":{"file":"I1"},"object_id":"I1","revision":"r1","filename":"a.pdf","content_type":"application/pdf"}`)
	transfer := object{"byte_length": 9, "sha256": digest([]byte("file body"))}
	eligibility := object{"eligible": true, "max_bytes": catalog.MaxFileBytes, "reason": nil}
	if download.Code != 200 || !reflect.DeepEqual(s.capture.Transfers, map[string]any{"a.pdf": []any{transfer}}) ||
		!reflect.DeepEqual(s.capture.Eligibility, map[string]any{"a.pdf": eligibility}) {
		t.Fatalf("download %d %s, captured %v and %v", download.Code, download.Body, s.capture.Transfers, s.capture.Eligibility)
	}
}

func TestLiveRequestLeavesLeaseRenewalUnblocked(t *testing.T) {
	arrived, release := make(chan struct{}, 1), make(chan struct{})
	var released sync.Once
	s := liveService(t, "github", []string{"acme/web"}, func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-release
		w.Write([]byte(`{"id":1}`))
	})
	t.Cleanup(func() { released.Do(func() { close(release) }) })
	requested, renewed := make(chan int, 1), make(chan int, 1)
	go func() { requested <- request(s, "user.get", `{}`).Code }()
	select {
	case <-arrived:
	case code := <-requested:
		t.Fatalf("request ended with %d before reaching the provider", code)
	case <-time.After(5 * time.Second):
		t.Fatal("request never reached the provider")
	}
	go func() { renewed <- post(s, "local", "application/json", "renew", `{"fence":1}`).Code }()
	select {
	case code := <-renewed:
		if code != 200 {
			t.Errorf("renew: %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("renewal waited for the provider")
	}
	released.Do(func() { close(release) })
	select {
	case code := <-requested:
		if code != 200 {
			t.Errorf("request: %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("request never finished")
	}
}

func TestProviderClientSendsOnlyToCatalogHostsAndLoopbackStandIns(t *testing.T) {
	destinations := catalog.Destinations{Hosts: []string{"api.github.com"}}
	for _, standIn := range []string{"http://example.com", "https://127.0.0.1:8443", "http://127.0.0.1:1/path", "http://localhost:1"} {
		if _, err := providerClient(destinations, standIn); err == nil {
			t.Errorf("accepted stand-in %s", standIn)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	client, err := providerClient(destinations, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Get("https://api.example.org/"); !errors.Is(err, catalog.ErrDestination) {
		t.Errorf("uncatalogued host: %v", err)
	}
	response, err := client.Get("https://api.github.com/user")
	if err != nil || response.StatusCode != 200 {
		t.Fatalf("catalogued host: %v", err)
	}
	response.Body.Close()
}
