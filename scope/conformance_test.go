package scope

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/zeroset-inc/nebula-connectors/protocol"
)

func TestSharedScopeConformance(t *testing.T) {
	for _, fixture := range []string{"scope-v1.json", "scope-v2.json"} {
		t.Run(fixture, func(t *testing.T) { checkSharedScopeCases(t, fixture) })
	}
}

func checkSharedScopeCases(t *testing.T, fixture string) {
	body, err := os.ReadFile("../nebula-connector-sdk/fixtures/" + fixture)
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name      string          `json:"name"`
		Scope     json.RawMessage `json:"scope"`
		Recurring bool            `json:"recurring"`
		Supported []string        `json:"supported"`
		Recursion Recursion       `json:"recursion"`
		Valid     bool            `json:"valid"`
		Metadata  json.RawMessage `json:"metadata"`
		Selection string          `json:"selection"`
		Reason    string          `json:"reason"`
	}
	if err = json.Unmarshal(body, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			var filter Filter
			err := protocol.DecodeControl(bytes.NewReader(tc.Scope), &filter)
			supported := map[string]bool{}
			for _, field := range tc.Supported {
				supported[field] = true
			}
			if err == nil {
				err = filter.Validate(tc.Recurring, supported)
			}
			if err == nil {
				err = filter.ValidateRecursion(tc.Recursion)
			}
			if (err == nil) != tc.Valid {
				t.Fatalf("valid=%v: %v", tc.Valid, err)
			}
			if !tc.Valid {
				return
			}
			var metadata protocol.ItemMetadata
			if err = protocol.DecodeControl(bytes.NewReader(tc.Metadata), &metadata); err != nil {
				t.Fatal(err)
			}
			selection, reason := filter.Select(metadata)
			if selection != tc.Selection || reason != tc.Reason {
				t.Fatalf("got %s/%s, want %s/%s", selection, reason, tc.Selection, tc.Reason)
			}
		})
	}
}
