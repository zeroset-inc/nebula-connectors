package scope

import (
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/zeroset-inc/nebula-connectors/protocol"
)

var allFilters = map[string]bool{"container": true, "content_type": true, "created_at": true, "modified_at": true}

func decodeScope(t *testing.T, body string) Filter {
	t.Helper()
	var f Filter
	if err := json.Unmarshal([]byte(body), &f); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return f
}

func TestVersionOneScopeKeepsItsEncodingAndDirectCoverage(t *testing.T) {
	stored := `{"containers":["folder","notes"],"content_types":["text/plain"],"created":{},"modified":{"from_ms":10}}`
	f := decodeScope(t, stored)
	if f.Version != 0 || !slices.Equal(f.Containers, []string{"folder", "notes"}) || f.IncludesSubfolders("folder") {
		t.Fatalf("decoded %+v", f)
	}
	for _, recursion := range []Recursion{"", RecursionNever, RecursionOptional, RecursionAlways} {
		if f.Validate(true, allFilters) != nil || f.ValidateRecursion(recursion) != nil {
			t.Fatalf("a version 1 scope became invalid under %q recursion", recursion)
		}
	}
	encoded, err := json.Marshal(f)
	if err != nil || string(encoded) != stored {
		t.Fatalf("re-encoded as %s: %v", encoded, err)
	}
	if encoded, _ = json.Marshal(Filter{}); string(encoded) != `{"containers":null,"created":{},"modified":{}}` {
		t.Fatalf("a draft's empty scope encodes as %s", encoded)
	}
}

func TestVersionTwoScopeKeepsEachContainersSubfolderChoice(t *testing.T) {
	stored := `{"version":2,"include":[{"id":"projects","recursive":true},{"id":"inbox","recursive":false}],"created":{},"modified":{}}`
	f := decodeScope(t, stored)
	if f.Version != Version2 || !slices.Equal(f.Containers, []string{"projects", "inbox"}) || !f.IncludesSubfolders("projects") || f.IncludesSubfolders("inbox") {
		t.Fatalf("decoded %+v", f)
	}
	if err := f.Validate(true, allFilters); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(f)
	if err != nil || string(encoded) != stored {
		t.Fatalf("re-encoded as %s: %v", encoded, err)
	}
	folder := "projects"
	if selection, reason := f.Select(protocol.ItemMetadata{ContainerID: &folder}); selection != "selected" || reason != "in_scope" {
		t.Fatalf("a file attributed to an included folder: %s/%s", selection, reason)
	}
}

func TestVersionTwoKeepsTheIncludeBounds(t *testing.T) {
	include := func(n int) string {
		entries := make([]string, n)
		for i := range entries {
			entries[i] = `{"id":"folder-` + strconv.Itoa(i) + `","recursive":true}`
		}
		return `{"version":2,"include":[` + strings.Join(entries, ",") + `]}`
	}
	if err := decodeScope(t, include(256)).Validate(false, allFilters); err != nil {
		t.Fatalf("256 includes: %v", err)
	}
	for name, body := range map[string]string{
		"257 includes": include(257),
		"overlong id":  `{"version":2,"include":[{"id":"` + strings.Repeat("a", 4097) + `","recursive":false}]}`,
	} {
		if err := decodeScope(t, body).Validate(true, allFilters); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if err := (Filter{Containers: []string{"a"}, Recursive: []string{"a"}}).Validate(false, allFilters); !errors.Is(err, ErrInvalid) {
		t.Fatalf("a version 1 scope claimed subfolders: %v", err)
	}
}

func TestSubfolderChoicesFollowTheProvidersRecursion(t *testing.T) {
	recursive := decodeScope(t, `{"version":2,"include":[{"id":"a","recursive":true}]}`)
	thisFolderOnly := decodeScope(t, `{"version":2,"include":[{"id":"a","recursive":false}]}`)
	mixed := decodeScope(t, `{"version":2,"include":[{"id":"a","recursive":true},{"id":"b","recursive":false}]}`)
	for recursion, refused := range map[Recursion][]Filter{
		"":              {recursive, thisFolderOnly, mixed},
		RecursionNever:  {mixed},
		RecursionAlways: {thisFolderOnly},
		"sometimes":     {recursive, thisFolderOnly},
	} {
		for _, f := range refused {
			if err := f.ValidateRecursion(recursion); !errors.Is(err, ErrInvalid) {
				t.Errorf("%q allowed %+v", recursion, f)
			}
		}
	}
}
