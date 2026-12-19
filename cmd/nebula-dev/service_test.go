package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func post(s *service, token, contentType, path, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest("POST", runPath+path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", contentType)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}

func githubService(t *testing.T) *service {
	t.Chdir("../..")
	c, err := load("github")
	if err != nil {
		t.Fatal(err)
	}
	return &service{bearer: "local", started: true, catalog: c}
}

func TestControlRequestsMatchTheHostedService(t *testing.T) {
	s := &service{bearer: "local", started: true}
	for _, tc := range []struct {
		token, contentType, body string
		status                   int
	}{
		{"wrong", "application/json", `{"fence":1}`, 401},
		{"local", "application/json", `{"fence":2}`, 400},
		{"local", "text/plain", `{"fence":1}`, 400},
		{"local", "application/json", `{"fence":1,"lease_ms":5}`, 400},
		{"local", "application/json", `{"fence":1e0}`, 200},
	} {
		w := post(s, tc.token, tc.contentType, "renew", tc.body)
		if w.Code != tc.status || w.Code == 200 && !strings.Contains(w.Body.String(), `"lease_remaining_ms":120000`) {
			t.Errorf("renew %s: %d %s", tc.body, w.Code, w.Body)
		}
	}
	w := post(s, "local", "application/json", "source-eligibility", `{"fence":1,"filename":"a.pdf","size_bytes":10}`)
	want := object{"eligible": true, "max_bytes": 196608, "reason": nil}
	if w.Code != 200 || len(s.checks) != 1 || !reflect.DeepEqual(s.checks[0]["reply"], want) || s.checks[0]["request"].(object)["filename"] != "a.pdf" {
		t.Errorf("eligibility: %d %v", w.Code, s.checks)
	}
}

func TestHTMLResponseLimit(t *testing.T) {
	s := githubService(t)
	for limit, status := range map[int]int{14: 200, 13: 400} {
		s.Steps = []step{{Operation: "user.get", Arguments: object{}, Reply: object{"html": "<&>"}}}
		w := post(s, "local", "application/json", "requests", fmt.Sprintf(`{"fence":1,"id":"a","operation":"user.get","arguments":{},"max_response_bytes":%d}`, limit))
		if w.Code != status || status == 200 && !strings.Contains(w.Body.String(), `"byte_length":14`) {
			t.Errorf("limit %d: %d %s", limit, w.Code, w.Body)
		}
	}
}

func TestLiveProviderReplyLeavesLeaseRenewalUnblocked(t *testing.T) {
	s := githubService(t)
	plans, output := io.Pipe()
	replies, input := io.Pipe()
	s.live, s.output, s.input = true, output, json.NewDecoder(replies)
	requested := make(chan int)
	go func() {
		requested <- post(s, "local", "application/json", "requests", `{"fence":1,"id":"a","operation":"user.get","arguments":{}}`).Code
	}()
	if _, err := bufio.NewReader(plans).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	renewed := make(chan int)
	go func() { renewed <- post(s, "local", "application/json", "renew", `{"fence":1}`).Code }()
	select {
	case code := <-renewed:
		if code != 200 {
			t.Errorf("renew: %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("renewal waited for the live provider reply")
	}
	fmt.Fprintln(input, `{"id":1}`)
	if code := <-requested; code != 200 {
		t.Errorf("request: %d", code)
	}
}
