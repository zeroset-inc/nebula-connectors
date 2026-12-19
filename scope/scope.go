package scope

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"

	"github.com/zeroset-inc/nebula-connectors/protocol"
)

type TimeRange struct {
	From *protocol.Integer `json:"from_ms,omitempty"`
	To   *protocol.Integer `json:"to_ms,omitempty"`
}

// Recursion is how far below a selected container a provider's selection can
// reach: never into subfolders, into them at the selector's choice, or always.
// The zero value is never.
type Recursion string

const (
	RecursionNever    Recursion = "never"
	RecursionOptional Recursion = "optional"
	RecursionAlways   Recursion = "always"
)

// Version2 scopes include each container with or without its subfolders. The
// zero Version is a version 1 scope, whose containers cover what their adapter
// read before scopes chose recursion.
const Version2 = 2

type Filter struct {
	Version    int
	Containers []string
	// Recursive lists the containers a version 2 scope includes with their
	// subfolders.
	Recursive    []string
	ContentTypes []string
	Created      TimeRange
	Modified     TimeRange
}

type includedContainer struct {
	ID        string `json:"id"`
	Recursive bool   `json:"recursive"`
}

type filterV1 struct {
	Containers   []string  `json:"containers"`
	ContentTypes []string  `json:"content_types,omitempty"`
	Created      TimeRange `json:"created,omitempty"`
	Modified     TimeRange `json:"modified,omitempty"`
}

type filterV2 struct {
	Version      int                 `json:"version"`
	Include      []includedContainer `json:"include"`
	ContentTypes []string            `json:"content_types,omitempty"`
	Created      TimeRange           `json:"created,omitempty"`
	Modified     TimeRange           `json:"modified,omitempty"`
}

var ErrInvalid = errors.New("invalid_scope")

func (f Filter) MarshalJSON() ([]byte, error) {
	if f.Version == 0 {
		return json.Marshal(filterV1{f.Containers, f.ContentTypes, f.Created, f.Modified})
	}
	include := make([]includedContainer, len(f.Containers))
	for i, id := range f.Containers {
		include[i] = includedContainer{ID: id, Recursive: f.IncludesSubfolders(id)}
	}
	return json.Marshal(filterV2{f.Version, include, f.ContentTypes, f.Created, f.Modified})
}

// UnmarshalJSON reads either version and refuses fields the other version
// owns, so a scope never mixes the two.
func (f *Filter) UnmarshalJSON(data []byte) error {
	var wire struct {
		Version    json.RawMessage `json:"version"`
		Containers []string        `json:"containers"`
		Include    []struct {
			ID        string `json:"id"`
			Recursive *bool  `json:"recursive"`
		} `json:"include"`
		ContentTypes []string  `json:"content_types"`
		Created      TimeRange `json:"created"`
		Modified     TimeRange `json:"modified"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return err
	}
	decoded := Filter{ContentTypes: wire.ContentTypes, Created: wire.Created, Modified: wire.Modified}
	switch {
	case wire.Version == nil && wire.Include == nil:
		decoded.Containers = wire.Containers
	case bytes.Equal(wire.Version, []byte("2")) && wire.Containers == nil:
		decoded.Version, decoded.Containers = Version2, make([]string, 0, len(wire.Include))
		for _, include := range wire.Include {
			if include.Recursive == nil {
				return ErrInvalid
			}
			decoded.Containers = append(decoded.Containers, include.ID)
			if *include.Recursive {
				decoded.Recursive = append(decoded.Recursive, include.ID)
			}
		}
	default:
		return ErrInvalid
	}
	*f = decoded
	return nil
}

func (f Filter) IncludesSubfolders(container string) bool {
	return slices.Contains(f.Recursive, container)
}

func (f Filter) Validate(recurring bool, supported map[string]bool) error {
	if f.Version != 0 && f.Version != Version2 || f.Version == 0 && len(f.Recursive) > 0 {
		return ErrInvalid
	}
	if len(f.Containers) == 0 || len(f.Containers) > 256 || len(f.ContentTypes) > 64 || recurring && f.Modified.To != nil {
		return ErrInvalid
	}
	for _, values := range [][]string{f.Containers, f.ContentTypes} {
		seen := map[string]bool{}
		for _, value := range values {
			if value == "" || len(value) > 4096 || seen[value] {
				return ErrInvalid
			}
			seen[value] = true
		}
	}
	for i, container := range f.Recursive {
		if !slices.Contains(f.Containers, container) || slices.Contains(f.Recursive[:i], container) {
			return ErrInvalid
		}
	}
	for _, r := range []TimeRange{f.Created, f.Modified} {
		if r.From != nil && *r.From < 0 || r.To != nil && *r.To < 0 || r.From != nil && r.To != nil && *r.From >= *r.To {
			return ErrInvalid
		}
	}
	for field, used := range map[string]bool{"container": true, "content_type": len(f.ContentTypes) > 0, "created_at": f.Created.From != nil || f.Created.To != nil, "modified_at": f.Modified.From != nil || f.Modified.To != nil} {
		if used && !supported[field] {
			return ErrInvalid
		}
	}
	return nil
}

// ValidateRecursion refuses a version 2 scope whose subfolder choices the
// provider does not offer. A version 1 scope keeps its coverage under any
// provider. A provider without recursion takes version 1 scopes only, which
// every released runner reads.
func (f Filter) ValidateRecursion(provider Recursion) error {
	allowed := f.Version == 0
	if !allowed {
		switch provider {
		case RecursionOptional:
			allowed = true
		case RecursionAlways:
			allowed = len(f.Recursive) == len(f.Containers)
		}
	}
	if !allowed {
		return ErrInvalid
	}
	return nil
}

// Select returns a bounded reason without treating absent metadata as a match.
func (f Filter) Select(m protocol.ItemMetadata) (selection, reason string) {
	if m.ContainerID == nil {
		return "error", "missing_metadata"
	}
	if !slices.Contains(f.Containers, *m.ContainerID) {
		return "excluded", "filtered"
	}
	if len(f.ContentTypes) > 0 && m.ContentType == nil {
		return "error", "missing_metadata"
	}
	if len(f.ContentTypes) > 0 && !slices.Contains(f.ContentTypes, *m.ContentType) {
		return "excluded", "filtered"
	}
	for _, item := range []struct {
		r     TimeRange
		value *protocol.Integer
	}{{f.Created, m.CreatedAtMS}, {f.Modified, m.ModifiedAtMS}} {
		if item.r.From == nil && item.r.To == nil {
			continue
		}
		if item.value == nil {
			return "error", "missing_metadata"
		}
		if item.r.From != nil && *item.value < *item.r.From || item.r.To != nil && *item.value >= *item.r.To {
			return "excluded", "filtered"
		}
	}
	return "selected", "in_scope"
}
