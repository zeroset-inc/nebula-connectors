package protocol

import (
	"encoding/json"
	"math/big"
)

// Integer accepts JSON's integral decimal and exponent forms without float rounding.
type Integer int64

func (i *Integer) UnmarshalJSON(data []byte) error {
	if !boundedNumber(json.Number(data)) {
		return invalid("integer")
	}
	n, ok := new(big.Rat).SetString(string(data))
	if !ok || !n.IsInt() || !n.Num().IsInt64() || n.Sign() < 0 || n.Num().Int64() > 9007199254740991 {
		return invalid("integer")
	}
	*i = Integer(n.Num().Int64())
	return nil
}

type Batch struct {
	ProtocolVersion Integer `json:"protocol_version"`
	BatchID         string  `json:"batch_id"`
	Fence           Integer `json:"fence"`
	Sequence        Integer `json:"sequence"`
	Events          []Event `json:"events"`
}

type Event interface{ event() }

type EventHeader struct {
	Type string `json:"type"`
}

func (EventHeader) event() {}

type Source struct {
	Authority string  `json:"authority"`
	ObjectID  string  `json:"object_id"`
	Revision  string  `json:"revision"`
	URL       *string `json:"url,omitempty"`
}

type Change struct {
	EventHeader
	ChangeID     string  `json:"change_id"`
	Source       Source  `json:"source"`
	ObservedAtMS Integer `json:"observed_at_ms"`
}

type Upsert struct {
	Change
	ObservationID string         `json:"observation_id"`
	Content       Content        `json:"content"`
	Permissions   Permissions    `json:"permissions"`
	Metadata      map[string]any `json:"metadata"`
}

type PermissionChange struct {
	Change
	Permissions Permissions `json:"permissions"`
}

type Withdraw struct {
	Change
	Evidence string `json:"evidence"`
}

type Presence struct {
	Change
	ObservationID string `json:"observation_id"`
}

type ItemMetadata struct {
	ContainerID  *string  `json:"container_id,omitempty"`
	Path         *string  `json:"path,omitempty"`
	ContentType  *string  `json:"content_type,omitempty"`
	CreatedAtMS  *Integer `json:"created_at_ms,omitempty"`
	ModifiedAtMS *Integer `json:"modified_at_ms,omitempty"`
	ByteLength   *Integer `json:"byte_length,omitempty"`
}

type ItemObserved struct {
	EventHeader
	ObservationID string       `json:"observation_id"`
	ScanID        string       `json:"scan_id"`
	Source        Source       `json:"source"`
	ObservedAtMS  Integer      `json:"observed_at_ms"`
	Metadata      ItemMetadata `json:"metadata"`
	Selection     string       `json:"selection"`
	Outcome       string       `json:"outcome"`
	Reason        string       `json:"reason"`
	SHA256        *string      `json:"sha256,omitempty"`
}

type Checkpoint struct {
	EventHeader
	Cursor map[string]any `json:"cursor"`
}

type SnapshotComplete struct {
	EventHeader
	ScanID        string  `json:"scan_id"`
	ScopeRevision Integer `json:"scope_revision"`
}

type Permissions interface{ permissions() }

type PermissionState struct {
	State string `json:"state"`
}

func (PermissionState) permissions() {}

type UnknownPermissions struct {
	PermissionState
	Reason string `json:"reason"`
}

type KnownPermissions struct {
	PermissionState
	Revision     string      `json:"revision"`
	ObservedAtMS Integer     `json:"observed_at_ms"`
	Allow        []Principal `json:"allow"`
	Deny         []Principal `json:"deny"`
}

type Principal struct {
	Authority string `json:"authority"`
	Kind      string `json:"kind"`
	ID        string `json:"id"`
}

type Content interface{ content() }

type ContentKind struct {
	Kind string `json:"kind"`
}

func (ContentKind) content() {}

type TextContent struct {
	ContentKind
	Text                  string `json:"text"`
	MediaType             string `json:"media_type"`
	RepresentationVersion string `json:"representation_version"`
}

type StructuredContent struct {
	ContentKind
	Value                 map[string]any `json:"value"`
	MediaType             string         `json:"media_type"`
	RepresentationVersion string         `json:"representation_version"`
}

type FileContent struct {
	ContentKind
	UploadID       string  `json:"upload_id"`
	SHA256         string  `json:"sha256"`
	ByteLength     Integer `json:"byte_length"`
	Filename       string  `json:"filename"`
	MediaType      string  `json:"media_type"`
	Representation string  `json:"representation"`
	ExportRevision *string `json:"export_revision,omitempty"`
}

func (e *Upsert) Filename() *string {
	if file, ok := e.Content.(*FileContent); ok {
		return &file.Filename
	}
	if name, ok := e.Metadata["filename"].(string); ok {
		return &name
	}
	return nil
}
