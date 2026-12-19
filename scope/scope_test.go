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

func TestScopeRefusesUnknownVersionsAndFieldsOfTheOtherVersion(t *testing.T) {
	for name, body := range map[string]string{
		"version 1 named":         `{"version":1,"containers":["a"]}`,
		"version 3":               `{"version":3,"include":[{"id":"a","recursive":true}]}`,
		"version as a string":     `{"version":"2","include":[{"id":"a","recursive":true}]}`,
		"version as a fraction":   `{"version":2.0,"include":[{"id":"a","recursive":true}]}`,
		"null version":            `{"version":null,"containers":["a"]}`,
		"containers in version 2": `{"version":2,"containers":["a"],"include":[{"id":"a","recursive":true}]}`,
		"include in version 1":    `{"containers":["a"],"include":[{"id":"a","recursive":true}]}`,
		"include without choice":  `{"version":2,"include":[{"id":"a"}]}`,
		"unknown include field":   `{"version":2,"include":[{"id":"a","recursive":true,"kind":"folder"}]}`,
		"exclusions":              `{"version":2,"include":[{"id":"a","recursive":true}],"exclude":[]}`,
		"provider filters":        `{"version":2,"include":[{"id":"a","recursive":true}],"filters":{}}`,
	} {
		var f Filter
		if err := json.Unmarshal([]byte(body), &f); err == nil {
			t.Errorf("%s: decoded %+v", name, f)
		}
	}
}

func TestVersionTwoKeepsTheIncludeCeilingAndUniqueness(t *testing.T) {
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
		"257 includes":   include(257),
		"no includes":    `{"version":2,"include":[]}`,
		"repeated id":    `{"version":2,"include":[{"id":"a","recursive":true},{"id":"a","recursive":false}]}`,
		"empty id":       `{"version":2,"include":[{"id":"","recursive":false}]}`,
		"overlong id":    `{"version":2,"include":[{"id":"` + strings.Repeat("a", 4097) + `","recursive":false}]}`,
		"modified bound": `{"version":2,"include":[{"id":"a","recursive":true}],"modified":{"to_ms":5}}`,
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
	for _, tc := range []struct {
		recursion Recursion
		allowed   []Filter
		refused   []Filter
	}{
		{"", nil, []Filter{recursive, thisFolderOnly, mixed}},
		{RecursionNever, nil, []Filter{recursive, thisFolderOnly, mixed}},
		{RecursionOptional, []Filter{recursive, thisFolderOnly, mixed}, nil},
		{RecursionAlways, []Filter{recursive}, []Filter{thisFolderOnly, mixed}},
		{"sometimes", nil, []Filter{recursive, thisFolderOnly}},
	} {
		for _, f := range tc.allowed {
			if err := f.ValidateRecursion(tc.recursion); err != nil {
				t.Errorf("%q refused %+v: %v", tc.recursion, f, err)
			}
		}
		for _, f := range tc.refused {
			if err := f.ValidateRecursion(tc.recursion); !errors.Is(err, ErrInvalid) {
				t.Errorf("%q allowed %+v", tc.recursion, f)
			}
		}
	}
}

func TestTimeWindowIsHalfOpenAndNeverSilentlyExpands(t *testing.T) {
	from, to := protocol.Integer(10), protocol.Integer(20)
	f := Filter{Containers: []string{"folder"}, Modified: TimeRange{From: &from, To: &to}}
	supported := map[string]bool{"container": true, "modified_at": true}
	if f.Validate(false, supported) != nil || f.Validate(true, supported) == nil {
		t.Fatal("modified-time upper bound must be one-time only")
	}
	for _, tc := range []struct {
		time *protocol.Integer
		want string
	}{{nil, "error"}, {&from, "selected"}, {&to, "excluded"}} {
		folder := "folder"
		got, _ := f.Select(protocol.ItemMetadata{ContainerID: &folder, ModifiedAtMS: tc.time})
		if got != tc.want {
			t.Fatalf("got %s want %s", got, tc.want)
		}
	}
	if f.Validate(false, map[string]bool{"container": true}) == nil {
		t.Fatal("unsupported filters accepted")
	}
	if got, _ := f.Select(protocol.ItemMetadata{}); got != "error" {
		t.Fatal("unknown membership must fail explicitly")
	}
}

func TestFilterUsesAndAcrossFieldsAndOrWithinField(t *testing.T) {
	f := Filter{Containers: []string{"a", "b"}, ContentTypes: []string{"application/pdf", "text/plain"}}
	container, kind := "b", "text/plain"
	if got, _ := f.Select(protocol.ItemMetadata{ContainerID: &container, ContentType: &kind}); got != "selected" {
		t.Fatal(got)
	}
	kind = "image/png"
	if got, _ := f.Select(protocol.ItemMetadata{ContainerID: &container, ContentType: &kind}); got != "excluded" {
		t.Fatal(got)
	}
}
