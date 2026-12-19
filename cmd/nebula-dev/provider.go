package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"

	"github.com/zeroset-inc/nebula-connectors/catalog"
)

func (s *service) provider(w http.ResponseWriter, r *http.Request, req object, file bool) (any, error) {
	id, _ := req["id"].(string)
	name, _ := req["operation"].(string)
	args, _ := req["arguments"].(object)
	filename, _ := req["filename"].(string)
	oid, _ := req["object_id"].(string)
	if id == "" || name == "" || args == nil || file && (filename == "" || oid == "") {
		return nil, invalid
	}
	input := catalog.Request{ID: id, Operation: name}
	input.Arguments, _ = json.Marshal(args)
	if v, ok := req["max_response_bytes"]; ok {
		n, ok := v.(json.Number)
		if !ok {
			return nil, invalid
		}
		limit, err := n.Int64()
		if err != nil {
			return nil, invalid
		}
		input.MaxResponseBytes = &limit
	}
	var plan catalog.Plan
	if s.catalog != nil {
		p, err := s.catalog.BoundedPlan(s.filter, input, "runner", file)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		plan = p
	}
	var reply any
	switch {
	case s.live:
		if plan.Credential != "bearer" || plan.Cursor != nil && plan.Cursor.Held {
			return nil, catalog.ErrPolicy
		}
		request, err := plan.NewRequest(r.Context(), "")
		if err != nil {
			return nil, err
		}
		var body any
		if request.Body != nil && request.Body != http.NoBody {
			data, err := io.ReadAll(request.Body)
			request.Body.Close()
			if err != nil {
				return nil, err
			}
			body = string(data)
		}
		headers := map[string]string{}
		for k := range request.Header {
			headers[k] = request.Header.Get(k)
		}
		kind := "json"
		if plan.File {
			kind = "file"
		} else if plan.Text {
			kind = "text"
		}
		op := object{"id": name, "url": request.URL.String(), "method": request.Method, "headers": headers,
			"body": body, "max_response_bytes": plan.MaxResponseBytes,
			"timeout_seconds": plan.TimeoutSeconds, "response": kind,
			"redirect_hosts": plan.RedirectHosts}
		if err = json.NewEncoder(os.Stdout).Encode(object{"request": req, "plan": op}); err != nil {
			return nil, err
		}
		if err = s.input.Decode(&reply); err != nil {
			return nil, err
		}
	case file:
		reply = s.Transfers[filename]
		if list, ok := reply.([]any); ok && len(list) > 0 {
			reply = list[0]
			if len(list) > 1 {
				s.Transfers[filename] = list[1:]
			}
		}
	default:
		if len(s.Steps) == 0 || s.Steps[0].Operation != name || !reflect.DeepEqual(s.Steps[0].Arguments, args) {
			return nil, fmt.Errorf("unexpected operation or arguments at step %d (%s)", len(s.operations)+1, name)
		}
		reply = s.Steps[0].Reply
		s.Steps = s.Steps[1:]
	}
	if file {
		s.files = append(s.files, req)
	} else {
		s.operations = append(s.operations, req)
	}
	fields, _ := reply.(object)
	if status, ok := fields["provider_status"]; ok {
		result := object{"attempt_id": id, "provider_status": status, "code": fields["code"], "retryable": false, "retry_after_seconds": 0}
		for _, key := range []string{"retryable", "retry_after_seconds"} {
			if v, ok := fields[key]; ok {
				result[key] = v
			}
		}
		w.WriteHeader(502)
		return result, nil
	}
	if file {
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
		result := object{"attempt_id": id, "upload_id": "upload-" + oid, "sha256": strings.Repeat("a", 64), "byte_length": 1024}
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
