package protocol

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	MaxBatchEvents   = 100
	MaxBatchBytes    = 1 << 20
	MaxCursorBytes   = 64 << 10
	MaxMetadataBytes = 32 << 10
	MaxDepth         = 64
	MaxNumberBytes   = 128
	MaxExponent      = 1024
)

// Rejection contains only service-owned codes and field paths, never input values.
type Rejection struct {
	Code  string `json:"code"`
	Field string `json:"field,omitempty"`
}

func (e *Rejection) Error() string { return e.Code + ": " + e.Field }

func invalid(field string) error { return &Rejection{Code: "invalid_request", Field: field} }

func boundedNumber(n json.Number) bool {
	if len(n) > MaxNumberBytes {
		return false
	}
	if at := strings.IndexAny(string(n), "eE"); at >= 0 {
		exponent, err := strconv.Atoi(string(n)[at+1:])
		return err == nil && exponent >= -MaxExponent && exponent <= MaxExponent
	}
	return true
}

func parseJSON(data []byte) (any, error) {
	if !utf8.Valid(data) || !validSurrogateEscapes(data) {
		return nil, invalid("batch")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	value, err := readValue(d, 0)
	if err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, invalid("batch")
	}
	return value, nil
}

// encoding/json otherwise replaces unmatched UTF-16 surrogates, aliasing identities.
func validSurrogateEscapes(data []byte) bool {
	inString := false
	for i := 0; i < len(data); i++ {
		if data[i] == '"' {
			inString = !inString
			continue
		}
		if !inString || data[i] != '\\' {
			continue
		}
		i++
		if i >= len(data) {
			return false
		}
		if data[i] != 'u' {
			continue
		}
		if i+4 >= len(data) {
			return false
		}
		value, err := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
		if err != nil {
			return false
		}
		i += 4
		if value >= 0xdc00 && value <= 0xdfff {
			return false
		}
		if value >= 0xd800 && value <= 0xdbff {
			if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
				return false
			}
			low, err := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return !inString
}

// Match compact UTF-8 JSON accounting without Go's optional HTML/JavaScript escapes.
func serializedSize(value any) int {
	switch v := value.(type) {
	case string:
		size := len(v) + 2
		for _, b := range []byte(v) {
			switch b {
			case '"', '\\', '\b', '\f', '\n', '\r', '\t':
				size++
			default:
				if b < 0x20 {
					size += 5
				}
			}
		}
		return size
	case map[string]any:
		size := 2
		for key, child := range v {
			size += serializedSize(key) + 1 + serializedSize(child) + 1
		}
		if len(v) > 0 {
			size--
		}
		return size
	case []any:
		size := 2
		for _, child := range v {
			size += serializedSize(child) + 1
		}
		if len(v) > 0 {
			size--
		}
		return size
	case json.Number:
		return len(v)
	case bool:
		if v {
			return 4
		}
		return 5
	case nil:
		return 4
	default:
		return MaxBatchBytes + 1
	}
}

func readValue(d *json.Decoder, depth int) (any, error) {
	token, err := d.Token()
	if err != nil {
		return nil, invalid("batch")
	}
	switch value := token.(type) {
	case json.Number:
		if !boundedNumber(value) {
			return nil, invalid("batch")
		}
	case string:
		if strings.ContainsRune(value, 0) {
			return nil, invalid("batch")
		}
	case json.Delim:
		if depth >= MaxDepth {
			return nil, invalid("batch")
		}
		switch value {
		case '{':
			object := make(map[string]any)
			for d.More() {
				key, err := d.Token()
				if err != nil {
					return nil, invalid("batch")
				}
				name, ok := key.(string)
				if !ok || strings.ContainsRune(name, 0) {
					return nil, invalid("batch")
				}
				if _, exists := object[name]; exists || name == "$serde_json::private::Number" || name == "$serde_json::private::RawValue" {
					return nil, invalid("batch")
				}
				child, err := readValue(d, depth+1)
				if err != nil {
					return nil, err
				}
				object[name] = child
			}
			if end, err := d.Token(); err != nil || end != json.Delim('}') {
				return nil, invalid("batch")
			}
			return object, nil
		case '[':
			array := make([]any, 0)
			for d.More() {
				child, err := readValue(d, depth+1)
				if err != nil {
					return nil, err
				}
				array = append(array, child)
			}
			if end, err := d.Token(); err != nil || end != json.Delim(']') {
				return nil, invalid("batch")
			}
			return array, nil
		default:
			return nil, invalid("batch")
		}
	}
	return token, nil
}

func decodeNumbered(data []byte, target any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	return d.Decode(target)
}

// V1Limits is fixed by protocol v1, not independently configurable per replica.
type Limits struct {
	MaxBatchEvents int `json:"max_batch_events"`
	MaxBatchBytes  int `json:"max_batch_bytes"`
	MaxCursorBytes int `json:"max_cursor_bytes"`
}

func V1Limits() Limits { return Limits{MaxBatchEvents, MaxBatchBytes, MaxCursorBytes} }
