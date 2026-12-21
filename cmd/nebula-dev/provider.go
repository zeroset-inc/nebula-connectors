package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"

	"github.com/zeroset-inc/nebula-connectors/catalog"
)

func (s *service) provider(ctx context.Context, w http.ResponseWriter, req object, input catalog.Request, file *transfer) (any, error) {
	id, name := input.ID, input.Operation
	args, _ := req["arguments"].(object)
	if id == "" || name == "" || args == nil || file != nil && (file.Filename == "" || file.ObjectID == "") {
		return nil, invalid
	}
	var plan catalog.Plan
	if s.catalog != nil {
		p, err := s.catalog.BoundedPlan(s.filter, input, "runner", file != nil)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		plan = p
	}
	var reply any
	switch {
	case s.live:
		var err error
		if reply, err = s.send(ctx, plan); err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		if file == nil {
			s.capture.Steps = append(s.capture.Steps, step{Operation: name, Arguments: args, Reply: reply})
		} else {
			replies, _ := s.capture.Transfers[file.Filename].([]any)
			s.capture.Transfers[file.Filename] = append(replies, reply)
		}
	case file != nil:
		reply = s.Transfers[file.Filename]
		if list, ok := reply.([]any); ok && len(list) > 0 {
			reply = list[0]
			if len(list) > 1 {
				s.Transfers[file.Filename] = list[1:]
			}
		}
	default:
		if len(s.Steps) == 0 || s.Steps[0].Operation != name || !reflect.DeepEqual(s.Steps[0].Arguments, args) {
			return nil, fmt.Errorf("unexpected operation or arguments at step %d (%s)", len(s.operations)+1, name)
		}
		reply = s.Steps[0].Reply
		s.Steps = s.Steps[1:]
	}
	if file != nil {
		s.files = append(s.files, req)
	} else {
		s.operations = append(s.operations, req)
	}
	fields, _ := reply.(object)
	if _, ok := fields["provider_status"]; ok {
		data, err := json.Marshal(fields)
		if err != nil {
			return nil, err
		}
		var failure catalog.FailureReply
		if err := json.Unmarshal(data, &failure); err != nil {
			return nil, invalid
		}
		reply = failure
	}
	if failure, ok := reply.(catalog.FailureReply); ok {
		failure.AttemptID = id
		failure.SetRetryAfter(w.Header())
		w.WriteHeader(failure.HTTPStatus())
		return failure, nil
	}
	if file != nil {
		if code, ok := fields["status"].(json.Number); ok {
			status, err := code.Int64()
			if err != nil || status < 200 || status > 599 {
				return nil, invalid
			}
			if delay, ok := fields["retry_after"]; ok {
				w.Header().Set("Retry-After", fmt.Sprint(delay))
			}
			w.WriteHeader(int(status))
			return nil, nil
		}
		if upload, ok := fields["unverified"]; ok {
			w.WriteHeader(202)
			return object{"attempt_id": id, "upload_id": upload}, nil
		}
		result := object{"attempt_id": id, "upload_id": "upload-" + file.ObjectID, "sha256": strings.Repeat("a", 64), "byte_length": 1024}
		for _, key := range []string{"sha256", "byte_length"} {
			if v, ok := fields[key]; ok {
				result[key] = v
			}
		}
		return result, nil
	}
	var data []byte
	if text, ok := reply.(string); ok {
		data = []byte(text)
	} else {
		// Measure compact provider JSON without expanding HTML into Unicode escapes.
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(reply); err != nil {
			return nil, err
		}
		data = bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	}
	if s.catalog != nil && int64(len(data)) > plan.MaxResponseBytes {
		return nil, catalog.ErrPolicy
	}
	return object{"attempt_id": id, "status": 200, "sha256": digest(data), "byte_length": len(data), "body": reply}, nil
}
