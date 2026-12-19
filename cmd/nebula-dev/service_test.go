package main

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zeroset-inc/nebula-connectors/catalog"
)

func TestLeaseAndFence(t *testing.T) {
	s := service{bearer: "local", started: true}
	for _, tc := range []struct {
		token, body string
		status      int
	}{{"wrong", `{"fence":1}`, 401}, {"local", `{"fence":2}`, 400}, {"local", `{"fence":1}`, 200}} {
		r := httptest.NewRequest("POST", runPath+"renew", strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != tc.status || w.Code == 200 && !strings.Contains(w.Body.String(), `"lease_remaining_ms":120000`) {
			t.Errorf("renew: %d %s", w.Code, w.Body)
		}
	}
}

func TestHTMLResponseLimit(t *testing.T) {
	t.Chdir("../..")
	c, err := load("github")
	if err != nil {
		t.Fatal(err)
	}
	for _, limit := range []string{"14", "13"} {
		s := service{catalog: c, scenario: scenario{Steps: []step{{Operation: "user.get", Arguments: object{}, Reply: object{"html": "<&>"}}}}}
		req := object{"id": "attempt", "operation": "user.get", "arguments": object{}, "max_response_bytes": json.Number(limit)}
		reply, err := s.provider(httptest.NewRecorder(), req, false)
		if limit == "14" {
			if err != nil || reply.(object)["byte_length"] != 14 {
				t.Fatalf("at limit: %v %v", reply, err)
			}
		} else if err != catalog.ErrPolicy {
			t.Errorf("over limit: %v", err)
		}
	}
}
