package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// SnapshotAbsent is the withdrawal evidence the service records when a
// complete scan of the current scope did not find a published item. Runners
// cannot send it.
const SnapshotAbsent = "snapshot_absent"

type Decoder struct {
	schema    *jsonschema.Schema
	stored    *jsonschema.Schema
	principal *jsonschema.Schema
}

// Event decodes an event the service stored, including withdrawals it inferred itself.
func (d *Decoder) Event(data json.RawMessage) (Event, error) {
	body, err := json.Marshal(struct {
		Version  int               `json:"protocol_version"`
		ID       string            `json:"batch_id"`
		Fence    int               `json:"fence"`
		Sequence int               `json:"sequence"`
		Events   []json.RawMessage `json:"events"`
	}{1, "dispatch", 1, 0, []json.RawMessage{data}})
	if err != nil {
		return nil, err
	}
	batch, err := d.decode(body, d.stored)
	if err != nil {
		return nil, err
	}
	return batch.Events[0], nil
}

type localOnly struct{}

func (localOnly) Load(string) (any, error) {
	return nil, errors.New("connector schema must contain all referenced resources")
}

const batchSchemaID = "urn:nebula:connectors:v1:batch"

// NewDecoder compiles the pinned canonical schema once. It performs no external loads.
func NewDecoder(schemaJSON []byte) (*Decoder, error) {
	c, err := batchCompiler(schemaJSON, false)
	if err != nil {
		return nil, err
	}
	schema, err := c.Compile(batchSchemaID)
	if err != nil {
		return nil, err
	}
	storedCompiler, err := batchCompiler(schemaJSON, true)
	if err != nil {
		return nil, err
	}
	stored, err := storedCompiler.Compile(batchSchemaID)
	if err != nil {
		return nil, err
	}
	principal, err := c.Compile(batchSchemaID + "#/definitions/Principal")
	if err != nil {
		return nil, err
	}
	limits, err := c.Compile(batchSchemaID + "#/definitions/ProtocolLimits")
	if err != nil {
		return nil, err
	}
	encoded, _ := json.Marshal(V1Limits())
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	if err = limits.Validate(value); err != nil {
		return nil, errors.New("protocol limits differ from canonical schema")
	}
	return &Decoder{schema: schema, stored: stored, principal: principal}, nil
}

func batchCompiler(schemaJSON []byte, includeSnapshotAbsence bool) (*jsonschema.Compiler, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schemaJSON))
	if err != nil {
		return nil, err
	}
	if includeSnapshotAbsence {
		root, _ := doc.(map[string]any)
		definitions, _ := root["definitions"].(map[string]any)
		withdraw, _ := definitions["Withdraw"].(map[string]any)
		properties, _ := withdraw["properties"].(map[string]any)
		evidence, _ := properties["evidence"].(map[string]any)
		values, ok := evidence["enum"].([]any)
		if !ok {
			return nil, errors.New("connector schema must enumerate withdrawal evidence")
		}
		evidence["enum"] = append(values, SnapshotAbsent)
	}
	c := jsonschema.NewCompiler()
	c.DefaultDraft(jsonschema.Draft7)
	c.UseLoader(localOnly{})
	return c, c.AddResource(batchSchemaID, doc)
}

// Decode checks wire shape and resource bounds; it does not authorize or admit work.
// Callers must also bound read time and concurrent requests at the transport boundary.
func (d *Decoder) Decode(r io.Reader) (*Batch, error) {
	data, err := io.ReadAll(io.LimitReader(r, MaxBatchBytes+1))
	if err != nil || len(data) > MaxBatchBytes {
		return nil, invalid("batch")
	}
	return d.decode(data, d.schema)
}

func (d *Decoder) decode(data []byte, schema *jsonschema.Schema) (*Batch, error) {
	value, err := parseJSON(data)
	if err != nil {
		return nil, err
	}
	if err := d.checkCollections(value); err != nil {
		return nil, err
	}
	if err := schema.Validate(value); err != nil {
		return nil, invalid("batch")
	}
	var wire struct {
		ProtocolVersion Integer           `json:"protocol_version"`
		BatchID         string            `json:"batch_id"`
		Fence           Integer           `json:"fence"`
		Sequence        Integer           `json:"sequence"`
		Events          []json.RawMessage `json:"events"`
	}
	if err := decodeNumbered(data, &wire); err != nil {
		return nil, invalid("batch")
	}
	batch := &Batch{ProtocolVersion: wire.ProtocolVersion, BatchID: wire.BatchID, Fence: wire.Fence, Sequence: wire.Sequence, Events: make([]Event, 0, len(wire.Events))}
	for index, raw := range wire.Events {
		event, err := decodeEvent(raw)
		if err != nil {
			return nil, invalid(fmt.Sprintf("events/%d", index))
		}
		if err := checkBytes(event, index); err != nil {
			return nil, err
		}
		batch.Events = append(batch.Events, event)
	}
	return batch, nil
}

// DecodeControl applies the protocol's JSON integrity bounds to control requests.
func DecodeControl(r io.Reader, target any) error {
	return DecodeControlLimit(r, target, 65536)
}

func DecodeControlLimit(r io.Reader, target any, limit int64) error {
	if limit < 1 || limit > 2<<20 {
		return invalid("request")
	}
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil || int64(len(data)) > limit {
		return invalid("request")
	}
	if _, err = parseJSON(data); err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	d.UseNumber()
	if d.Decode(target) != nil {
		return invalid("request")
	}
	return nil
}

// Limit error expansion: the validator collects errors across every array element.
func (d *Decoder) checkCollections(value any) error {
	root, _ := value.(map[string]any)
	events, _ := root["events"].([]any)
	if len(events) > MaxBatchEvents {
		return invalid("events")
	}
	for index, value := range events {
		event, _ := value.(map[string]any)
		field := fmt.Sprintf("events/%d", index)
		metadata, _ := event["metadata"].(map[string]any)
		if len(metadata) > 64 {
			return invalid(field + "/metadata")
		}
		permissions, _ := event["permissions"].(map[string]any)
		for _, name := range []string{"allow", "deny"} {
			principals, _ := permissions[name].([]any)
			if len(principals) > 1024 {
				return invalid(field + "/permissions/" + name)
			}
			for index, principal := range principals {
				if err := d.principal.Validate(principal); err != nil {
					return invalid(fmt.Sprintf("%s/permissions/%s/%d", field, name, index))
				}
			}
		}
	}
	return nil
}

func decodeEvent(raw json.RawMessage) (Event, error) {
	var tags struct {
		Type    string `json:"type"`
		Content struct {
			Kind string `json:"kind"`
		} `json:"content"`
		Permissions struct {
			State string `json:"state"`
		} `json:"permissions"`
	}
	if err := json.Unmarshal(raw, &tags); err != nil {
		return nil, err
	}
	var permissions Permissions
	switch tags.Permissions.State {
	case "unavailable":
		permissions = &PermissionState{}
	case "unknown":
		permissions = &UnknownPermissions{}
	case "known":
		permissions = &KnownPermissions{}
	}
	var event Event
	switch tags.Type {
	case "upsert":
		var content Content
		switch tags.Content.Kind {
		case "text":
			content = &TextContent{}
		case "structured":
			content = &StructuredContent{}
		case "file":
			content = &FileContent{}
		default:
			return nil, invalid("content")
		}
		if permissions == nil {
			return nil, invalid("permissions")
		}
		event = &Upsert{Content: content, Permissions: permissions}
	case "permissions":
		if permissions == nil {
			return nil, invalid("permissions")
		}
		event = &PermissionChange{Permissions: permissions}
	case "withdraw":
		event = &Withdraw{}
	case "presence":
		event = &Presence{}
	case "checkpoint":
		event = &Checkpoint{}
	case "snapshot_complete":
		event = &SnapshotComplete{}
	case "item_observed":
		event = &ItemObserved{}
	default:
		return nil, invalid("type")
	}
	return event, decodeNumbered(raw, event)
}

func checkBytes(event Event, index int) error {
	field := fmt.Sprintf("events/%d", index)
	switch e := event.(type) {
	case *Upsert:
		for key, value := range e.Metadata {
			if len(key) > 64 {
				return invalid(field + "/metadata")
			}
			if s, ok := value.(string); ok && len(s) > 1024 {
				return invalid(field + "/metadata")
			}
		}
		if serializedSize(e.Metadata) > MaxMetadataBytes {
			return invalid(field + "/metadata")
		}
	case *Checkpoint:
		if serializedSize(e.Cursor) > MaxCursorBytes {
			return invalid(field + "/cursor")
		}
	}
	return nil
}
