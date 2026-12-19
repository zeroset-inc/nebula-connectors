package protocol_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/zeroset-inc/nebula-connectors/protocol"
)

const contractRoot = "../nebula-connector-sdk/"

func decoder(t *testing.T) *protocol.Decoder {
	t.Helper()
	schema, err := os.ReadFile(contractRoot + "schema/protocol-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := protocol.NewDecoder(schema)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func numbered(t *testing.T, data []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var value any
	if err := d.Decode(&value); err != nil {
		t.Fatal(err)
	}
	return value
}

func marshal(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestSharedFixturesDecodeWithoutLosingFields(t *testing.T) {
	d := decoder(t)
	data, err := os.ReadFile(contractRoot + "fixtures/protocol-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name     string
		Valid    bool
		Instance json.RawMessage
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no shared fixtures")
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()
			got, err := d.Decode(bytes.NewReader(c.Instance))
			if !c.Valid {
				assertRejected(t, got, err)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(numbered(t, c.Instance), numbered(t, marshal(t, got))) {
				t.Fatalf("typed decoding lost or changed fields: %s", marshal(t, got))
			}
		})
	}
}

func assertRejected(t *testing.T, got *protocol.Batch, err error) {
	t.Helper()
	var rejection *protocol.Rejection
	if got != nil || !errors.As(err, &rejection) || rejection.Code != "invalid_request" || len(rejection.Error()) > 256 {
		t.Fatalf("expected bounded invalid_request and no batch, got %v, %v", got, err)
	}
}

func upsert(t *testing.T) map[string]any {
	t.Helper()
	return numbered(t, []byte(`{"type":"upsert","change_id":"change","observation_id":"observation","source":{"authority":"provider","object_id":"object","revision":"revision"},"observed_at_ms":0,"content":{"kind":"text","text":"","media_type":"text/plain","representation_version":"1"},"permissions":{"state":"unavailable"},"metadata":{}}`)).(map[string]any)
}

func batch(events ...any) map[string]any {
	return map[string]any{"protocol_version": 1, "batch_id": "batch", "sequence": 0, "fence": 1, "events": events}
}

func TestUTF8AndSerializedByteLimits(t *testing.T) {
	d := decoder(t)
	type byteCase struct {
		name  string
		event map[string]any
		valid bool
	}
	var cases []byteCase
	for _, n := range []int{32, 33} {
		e := upsert(t)
		e["metadata"] = map[string]any{strings.Repeat("é", n): "value"}
		cases = append(cases, byteCase{fmt.Sprintf("key_%d_bytes", 2*n), e, n == 32})
	}
	for _, n := range []int{512, 513} {
		e := upsert(t)
		e["metadata"] = map[string]any{"key": strings.Repeat("é", n)}
		cases = append(cases, byteCase{fmt.Sprintf("value_%d_bytes", 2*n), e, n == 512})
	}
	for _, extra := range []int{0, 1} {
		e := upsert(t)
		metadata := map[string]any{}
		for i := 0; i < 32; i++ {
			metadata[fmt.Sprintf("k%02d", i)] = strings.Repeat("x", 1015)
		}
		metadata["k00"] = strings.Repeat("x", 1014+extra)
		if size := len(marshal(t, metadata)); size != protocol.MaxMetadataBytes+extra {
			t.Fatalf("bad boundary setup: %d", size)
		}
		e["metadata"] = metadata
		cases = append(cases, byteCase{fmt.Sprintf("total_%d", extra), e, extra == 0})
		cases = append(cases, byteCase{fmt.Sprintf("cursor_%d", extra), map[string]any{"type": "checkpoint", "cursor": map[string]any{"token": strings.Repeat("x", protocol.MaxCursorBytes-12+extra)}}, extra == 0})
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := d.Decode(bytes.NewReader(marshal(t, batch(c.event))))
			if c.valid {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				assertRejected(t, got, err)
			}
		})
	}
}

func TestNumbersPreservePrecisionAndIntegralJSONForms(t *testing.T) {
	d := decoder(t)
	got, err := d.Decode(strings.NewReader(`{"protocol_version":1.0,"batch_id":"batch","sequence":0,"fence":9007199254740991e0,"events":[{"type":"checkpoint","cursor":{"precise":123456789012345678901234567890,"decimal":0.1234567890123456789}},{"type":"snapshot_complete","scan_id":"scan","scope_revision":2e0}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if got.ProtocolVersion != 1 || got.Fence != 9007199254740991 {
		t.Fatalf("integer rounding: %+v", got)
	}
	cursor := got.Events[0].(*protocol.Checkpoint).Cursor
	if cursor["precise"] != json.Number("123456789012345678901234567890") || cursor["decimal"] != json.Number("0.1234567890123456789") {
		t.Fatalf("number rounding: %v", cursor)
	}
	if got.Events[1].(*protocol.SnapshotComplete).ScopeRevision != 2 {
		t.Fatal("exponent integer lost")
	}
}

func TestRejectsAmbiguousOrUnboundedJSONWithoutEchoingInput(t *testing.T) {
	d := decoder(t)
	const prefix = `{"protocol_version":1,"batch_id":"secret-token","sequence":0,"fence":1,"events":[{"type":"checkpoint","cursor":`
	const suffix = `}]}`
	valid := prefix + `{}` + suffix
	cases := map[string]string{
		"duplicate_key":     prefix + `{"secret-token":1,"secret-token":2}` + suffix,
		"escaped_duplicate": prefix + `{"a":1,"\u0061":2}` + suffix,
		"trailing_json":     valid + `{}`,
		"trailing_junk":     valid + `secret-token`,
		"malformed":         prefix,
		"invalid_utf8":      strings.Replace(valid, "secret-token", string([]byte{0xff}), 1),
		"depth":             prefix + strings.Repeat(`{"a":`, protocol.MaxDepth) + `{}` + strings.Repeat(`}`, protocol.MaxDepth) + suffix,
		"exponent":          prefix + `{"a":1e100000000}` + suffix,
		"negative_exponent": prefix + `{"a":1e-100000000}` + suffix,
		"number_length":     prefix + `{"a":` + strings.Repeat("9", protocol.MaxNumberBytes+1) + `}` + suffix,
		"unknown_field":     strings.Replace(valid, `"fence":1`, `"fence":1,"secret-token":true`, 1),
		"unsafe_integer":    strings.Replace(valid, `"fence":1`, `"fence":9007199254740992`, 1),
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := d.Decode(strings.NewReader(input))
			assertRejected(t, got, err)
			if strings.Contains(err.Error(), "secret-token") {
				t.Fatalf("input leaked: %v", err)
			}
		})
	}
	for _, extra := range []int{0, 1} {
		input := valid + strings.Repeat(" ", protocol.MaxBatchBytes-len(valid)+extra)
		reader := strings.NewReader(input + strings.Repeat(" ", 1024))
		got, err := d.Decode(io.LimitReader(reader, int64(len(input))))
		if extra == 0 {
			if err != nil {
				t.Fatal(err)
			}
		} else {
			assertRejected(t, got, err)
		}
		if consumed := len(input) + 1024 - reader.Len(); consumed > protocol.MaxBatchBytes+1 {
			t.Fatalf("read %d bytes", consumed)
		}
	}
}

func TestSchemaCannotLoadExternalReferences(t *testing.T) {
	for _, ref := range []string{"file:///etc/passwd", "https://example.com/schema.json"} {
		_, err := protocol.NewDecoder(marshal(t, map[string]any{"$ref": ref}))
		if err == nil {
			t.Fatalf("accepted external schema: %s", ref)
		}
	}
}

func TestCompactMetadataMatchesUTF8JSONSize(t *testing.T) {
	d := decoder(t)
	for _, value := range []string{strings.Repeat("<>&", 341), strings.Repeat("\u2028\u2029", 170)} {
		e := upsert(t)
		metadata := map[string]any{}
		for i := 0; i < 31; i++ {
			metadata[fmt.Sprintf("k%02d", i)] = value
		}
		e["metadata"] = metadata
		if _, err := d.Decode(bytes.NewReader(marshal(t, batch(e)))); err != nil {
			t.Fatal(err)
		}
	}
}

func TestUnicodeIdentifiersArePreservedOrRejected(t *testing.T) {
	d := decoder(t)
	for _, c := range []struct {
		encoded, want string
		valid         bool
	}{
		{`\ud800`, "", false}, {`\udfff`, "", false}, {`\ud800x`, "", false},
		{`\ud800\ud800`, "", false}, {`\ud83d\ude00`, "😀", true},
		{`\ufffd`, "�", true}, {`\\ud800`, `\ud800`, true},
	} {
		t.Run(c.encoded, func(t *testing.T) {
			input := strings.Replace(string(marshal(t, batch(upsert(t)))), `"object_id":"object"`, `"object_id":"`+c.encoded+`"`, 1)
			got, err := d.Decode(strings.NewReader(input))
			if !c.valid {
				assertRejected(t, got, err)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.Events[0].(*protocol.Upsert).Source.ObjectID != c.want {
				t.Fatalf("identifier changed: %+v", got)
			}
		})
	}
	got, err := d.Decode(strings.NewReader(`{"protocol_version":1,"batch_id":"batch","sequence":0,"fence":1,"events":[{"type":"checkpoint","cursor":{"\ud800":"value"}}]}`))
	assertRejected(t, got, err)
}

func TestCardinalityLimitsRejectBeforeSchemaErrorExpansion(t *testing.T) {
	d := decoder(t)
	e := upsert(t)
	e["permissions"] = map[string]any{"state": "known", "revision": "r", "observed_at_ms": 0, "allow": make([]any, 1025), "deny": []any{}}
	metadata := upsert(t)
	keys := map[string]any{}
	for i := 0; i < 65; i++ {
		keys[fmt.Sprint(i)] = true
	}
	metadata["metadata"] = keys
	for _, c := range []struct {
		input any
		field string
	}{
		{batch(make([]any, 10000)...), "events"},
		{batch(e), "events/0/permissions/allow"},
		{batch(metadata), "events/0/metadata"},
	} {
		got, err := d.Decode(bytes.NewReader(marshal(t, c.input)))
		assertRejected(t, got, err)
		if err.(*protocol.Rejection).Field != c.field {
			t.Fatalf("got %v, want bound at %s", err, c.field)
		}
	}
}

func TestInvalidPrincipalStopsValidationAtItsField(t *testing.T) {
	d := decoder(t)
	e := upsert(t)
	e["permissions"] = map[string]any{"state": "known", "revision": "r", "observed_at_ms": 0, "allow": make([]any, 1024), "deny": []any{}}
	events := make([]any, 100)
	for i := range events {
		events[i] = e
	}
	got, err := d.Decode(bytes.NewReader(marshal(t, batch(events...))))
	assertRejected(t, got, err)
	if err.(*protocol.Rejection).Field != "events/0/permissions/allow/0" {
		t.Fatalf("unexpected rejection: %v", err)
	}
}

func TestSharedJSONIntegrity(t *testing.T) {
	data, err := os.ReadFile(contractRoot + "fixtures/integrity-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name, Wire string
		Valid      bool
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	d := decoder(t)
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			_, err := d.Decode(strings.NewReader(c.Wire))
			if (err == nil) != c.Valid {
				t.Fatalf("valid=%v: %v", c.Valid, err)
			}
		})
	}
}

func TestOnlyStoredWithdrawalsMayCarrySnapshotAbsence(t *testing.T) {
	d := decoder(t)
	withdraw := `{"type":"withdraw","change_id":"change","source":{"authority":"account","object_id":"object","revision":"scan"},"observed_at_ms":1,"evidence":"snapshot_absent"}`
	event, err := d.Event(json.RawMessage(withdraw))
	if err != nil {
		t.Fatalf("stored absence withdrawal rejected: %v", err)
	}
	if evidence := event.(*protocol.Withdraw).Evidence; evidence != protocol.SnapshotAbsent {
		t.Fatalf("evidence %q", evidence)
	}
	batch := `{"protocol_version":1,"batch_id":"batch","fence":1,"sequence":0,"events":[` + withdraw + `]}`
	if _, err = d.Decode(strings.NewReader(batch)); err == nil {
		t.Fatal("a runner batch claimed snapshot absence")
	}
}
