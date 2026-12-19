package main

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zeroset-inc/nebula-connectors/catalog"
	"github.com/zeroset-inc/nebula-connectors/scope"
)

func TestCatalogBeforeIO(t *testing.T) {
	t.Chdir("../..")
	c, err := load("github")
	if err != nil {
		t.Fatal(err)
	}
	selected := scope.Filter{Containers: []string{"acme/web"}}
	for _, args := range []string{`{"extra":"x"}`, `{"owner":"acme","repo":"other","state":"all","sort":"created","direction":"asc","per_page":"4","page":"1"}`} {
		op := "user.get"
		if strings.Contains(args, "owner") {
			op = "issues.list"
		}
		if _, err := c.BoundedPlan(selected, catalog.Request{Operation: op, Arguments: json.RawMessage(args)}, "runner", false); err == nil {
			t.Errorf("accepted %s", args)
		}
	}
}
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
		reply, err := s.provider(httptest.NewRecorder(), httptest.NewRequest("POST", runPath+"requests", nil), req, false)
		if limit == "14" {
			if err != nil || reply.(object)["byte_length"] != 14 {
				t.Fatalf("at limit: %v %v", reply, err)
			}
		} else if err != catalog.ErrPolicy {
			t.Errorf("over limit: %v", err)
		}
	}
}
