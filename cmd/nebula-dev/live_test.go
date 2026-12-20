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
	_, destinations, err := catalog.Index([]*catalog.Catalog{c})
	if err != nil {
		t.Fatal(err)
	}
	client, err := providerClient(destinations, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return &service{bearer: "local", started: true, live: true, catalog: c, client: client, token: "token",
		cursors: map[string]issuedCursor{}, filter: scope.Filter{Containers: containers},
		capture: scenario{Steps: []step{}, Transfers: map[string]any{}, Eligibility: map[string]any{}}}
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
	s := liveService(t, "github", []string{"acme/web"}, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "3")
		w.WriteHeader(429)
	})
	live := request(s, "user.get", `{}`)
	want := `{"attempt_id":"a","code":"provider_rejected","provider_status":429,"retry_after_seconds":3,"retryable":true}`
	if live.Code != 502 || strings.TrimSpace(live.Body.String()) != want {
		t.Fatalf("%d %s", live.Code, live.Body)
	}
	if again := replay(t, s, "user.get", `{}`); again.Code != 502 || again.Body.String() != live.Body.String() {
		t.Fatalf("replay %d %s", again.Code, again.Body)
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
	for _, refused := range []int{
		request(s, "files.list_folder_continue", `{"cursor":"unissued"}`).Code,
		request(s, "files.list_folder_continue", `{"cursor":"unselected"}`).Code,
		byReference("unissued"),
	} {
		if refused != 400 || len(bodies) != 1 {
			t.Fatalf("unissued or unselected cursor: %d after %d provider requests", refused, len(bodies))
		}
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
	s := liveService(t, "github", []string{"acme/web"}, func(w http.ResponseWriter, r *http.Request) {
		leave()
		w.Write([]byte(`{"id":1}`))
	})
	r := httptest.NewRequestWithContext(connector, "POST", runPath+"requests",
		strings.NewReader(`{"fence":1,"id":"a","operation":"user.get","arguments":{}}`))
	r.Header.Set("Authorization", "Bearer local")
	r.Header.Set("Content-Type", "application/json")
	s.ServeHTTP(httptest.NewRecorder(), r)
	if len(s.capture.Steps) != 0 {
		t.Fatalf("captured %v", s.capture.Steps)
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
	requested := make(chan int)
	go func() { requested <- request(s, "user.get", `{}`).Code }()
	<-arrived
	renewed := make(chan int)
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
	if code := <-requested; code != 200 {
		t.Errorf("request: %d", code)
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
