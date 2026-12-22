package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const testCollection = "0190aaaa-bbbb-7ccc-8ddd-eeeeffff0000"

// service stands in for Nebula: it accepts an identical replay of a memory ID
// and answers changed content with 409.
type service struct {
	*testing.T
	server    *httptest.Server
	stored    map[string]storeRequest
	order     []string
	exchanges int
	token     string
	answer    func(storeRequest) int
}

func newService(t *testing.T) *service {
	s := &service{T: t, stored: map[string]storeRequest{}, token: "first"}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api-keys/exchange", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		if json.NewDecoder(r.Body).Decode(&body) != nil || body["api_key"] != "key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		s.exchanges++
		json.NewEncoder(w).Encode(object{"access_token": s.token, "token_type": "Bearer", "expires_at": time.Now().Add(time.Hour).Unix()})
	})
	mux.HandleFunc("POST /v2/collections/"+testCollection+"/memories", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+s.token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body storeRequest
		decoder := json.NewDecoder(r.Body)
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&body); err != nil || !uuidPattern.MatchString(body.MemoryID) ||
			body.Content.Kind != "conversation" || len(body.Content.Messages) < 2 {
			t.Errorf("invalid request %+v: %v", body, err)
		}
		if s.answer != nil {
			if status := s.answer(body); status != 0 {
				w.WriteHeader(status)
				return
			}
		}
		if held, ok := s.stored[body.MemoryID]; ok {
			if !reflect.DeepEqual(held.Content, body.Content) {
				w.WriteHeader(http.StatusConflict)
				return
			}
			if !reflect.DeepEqual(held.Metadata, body.Metadata) {
				t.Errorf("replay changed metadata from %v to %v", held.Metadata, body.Metadata)
			}
		} else {
			s.stored[body.MemoryID] = body
			s.order = append(s.order, body.MemoryID)
		}
		w.WriteHeader(http.StatusAccepted)
	})
	s.server = httptest.NewServer(mux)
	t.Cleanup(s.server.Close)
	return s
}

func (s *service) client() *nebula {
	s.Helper()
	n, err := newNebula(s.server.URL, s.server.URL+"/api-keys/exchange", "key", testCollection)
	if err != nil {
		s.Fatal(err)
	}
	return n
}

func (s *service) watch(f *fixture) *watcher {
	w, client := f.watch(true), s.client()
	w.progress, w.finished = 0, true
	w.emit = func(turn Turn, sent int) error { return client.store(context.Background(), turn, sent) }
	return w
}

func (s *service) texts() []string {
	var all []string
	for _, id := range s.order {
		var parts []string
		for _, m := range s.stored[id].Content.Messages[1:] {
			parts = append(parts, m.Role+":"+m.Content)
		}
		all = append(all, strings.Join(parts, " "))
	}
	return all
}

func (s *service) want(texts ...string) {
	s.Helper()
	if got := s.texts(); strings.Join(got, "\n") != strings.Join(texts, "\n") {
		s.Fatalf("stored %q, want %q", got, texts)
	}
}

func TestStoresFinishedTurnsOnce(t *testing.T) {
	f, s := newFixture(t), newService(t)
	w := s.watch(f)
	f.append(record("user", "u1", "one", nil), reply("a1", "working", "tool_use"))
	f.poll(w)
	f.poll(w)
	if err := w.poll(true); err != nil {
		t.Fatal(err)
	}
	s.want()
	f.append(reply("a2", "done", "end_turn"))
	f.poll(w)
	f.poll(w)
	s.want("user:one assistant:working assistant:done")

	// A stop hook can send a finished agent back to work, before or after a restart.
	f.append(reply("a3", "more", "end_turn"))
	f.poll(w)
	f.poll(w)
	w = s.watch(f)
	f.append(reply("a4", "again", "end_turn"))
	f.poll(w)
	f.poll(w)
	s.want("user:one assistant:working assistant:done", "assistant:more", "assistant:again")
	if s.exchanges != 2 {
		t.Errorf("exchanged the key %d times for two processes", s.exchanges)
	}
	first := s.stored[s.order[0]]
	if about := first.Content.Messages[0]; about.Role != "system" || !strings.Contains(about.Content, "/work/app") || !strings.Contains(about.Content, "2026-01-02T03:04:05Z") {
		t.Errorf("missing context: %+v", about)
	}
}

func TestReplayAfterLostStateStoresNothingNew(t *testing.T) {
	f, s := newFixture(t), newService(t)
	f.append(record("user", "u1", "one", nil), reply("a1", "done", "end_turn"), record("user", "u2", "two", nil), reply("a2", "done", "end_turn"))
	for range 2 {
		w := s.watch(f)
		f.poll(w)
		f.poll(w)
		if _, waiting := w.pending(); waiting {
			t.Fatal("replay was not accepted")
		}
		f.state += ".lost"
	}
	s.want("user:one assistant:done", "user:two assistant:done")
}

func TestOutageLosesNothing(t *testing.T) {
	f, s := newFixture(t), newService(t)
	for _, status := range []int{503, 429, 421, 502} {
		s.answer = func(storeRequest) int { return status }
		f.append(record("user", "u"+http.StatusText(status), "during "+http.StatusText(status), nil), reply("a"+http.StatusText(status), "done", "end_turn"))
	}
	w := s.watch(f)
	f.poll(w)
	f.poll(w)
	due, waiting := w.pending()
	if !waiting || !due.After(f.clock) {
		t.Fatalf("not backing off: due %s, waiting %v", due, waiting)
	}
	s.answer = nil
	f.poll(w)
	s.want()
	f.clock = due
	w = s.watch(f)
	f.poll(w)
	f.poll(w)
	if len(s.order) != 4 {
		t.Fatalf("stored %q", s.texts())
	}

	s.server.Close()
	f.append(record("user", "u9", "offline", nil), reply("a9", "done", "end_turn"))
	f.poll(w)
	f.poll(w)
	if _, waiting := w.pending(); !waiting {
		t.Fatal("an unreachable service must leave the turn pending")
	}
}

func TestOneFailingTurnDoesNotHoldOtherSessions(t *testing.T) {
	f, s := newFixture(t), newService(t)
	s.answer = func(r storeRequest) int {
		if r.Content.Messages[1].Content == "bad" {
			return http.StatusInternalServerError
		}
		return 0
	}
	f.append(record("user", "u1", "bad", nil), reply("a1", "done", "end_turn"))
	f.path = filepath.Join(filepath.Dir(f.path), "s2.jsonl")
	f.append(record("user", "u2", "good", object{"sessionId": "s2"}), reply("a2", "done", "end_turn"))
	w := s.watch(f)
	f.poll(w)
	f.poll(w)
	s.want("user:good assistant:done")
	s.answer, f.clock = nil, f.clock.Add(time.Minute)
	f.poll(w)
	f.poll(w)
	s.want("user:good assistant:done", "user:bad assistant:done")
}

func TestServiceAnswers(t *testing.T) {
	turn := Turn{ID: digest("t"), Messages: []Message{{"user", "hi"}}, StartedAt: start, Trigger: "human"}
	for status, stops := range map[int]bool{400: false, 409: false, 413: false, 403: true, 404: true} {
		s := newService(t)
		s.answer = func(storeRequest) int { return status }
		err := s.client().store(t.Context(), turn, 0)
		if stops != (err != nil) || errors.As(err, new(*deferred)) {
			t.Errorf("HTTP %d gave %v", status, err)
		}
	}

	s := newService(t)
	n := s.client()
	if err := n.store(t.Context(), turn, 0); err != nil {
		t.Fatal(err)
	}
	s.token = "second"
	if err := n.store(t.Context(), turn, 0); err != nil || s.exchanges != 2 {
		t.Errorf("a revoked token was not replaced: %v after %d exchanges", err, s.exchanges)
	}
	n.key, n.token = "wrong", ""
	if err := n.store(t.Context(), turn, 0); err == nil || strings.Contains(err.Error(), "wrong") {
		t.Errorf("bad key gave %v", err)
	}
}

func TestCredentialsStayWithTheirService(t *testing.T) {
	for _, urls := range [][2]string{
		{"https://api.example.com", ""}, {"", "https://auth.example.com/x"},
		{"http://api.example.com", "https://auth.example.com/x"}, {"https://u:p@api.example.com", "https://auth.example.com/x"},
	} {
		if _, err := newNebula(urls[0], urls[1], "key", testCollection); err == nil {
			t.Errorf("accepted %v", urls)
		}
	}
	reached := false
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
	defer elsewhere.Close()
	redirect := httptest.NewServer(http.RedirectHandler(elsewhere.URL, http.StatusTemporaryRedirect))
	defer redirect.Close()
	n, err := newNebula(redirect.URL, redirect.URL+"/x", "key", testCollection)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.authenticate(t.Context()); err == nil || reached {
		t.Errorf("followed a redirect with the key: %v", err)
	}
}

func TestStateBelongsToOneDestination(t *testing.T) {
	f := newFixture(t)
	f.watch(true)
	if _, err := newWatcher(f.root, []string{"/work/app"}, f.state, "https://api.example.com/c", false); err == nil {
		t.Fatal("reused another destination's position")
	}
}
