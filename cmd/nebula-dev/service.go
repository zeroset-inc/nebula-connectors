package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/zeroset-inc/nebula-connectors/catalog"
	"github.com/zeroset-inc/nebula-connectors/protocol"
	"github.com/zeroset-inc/nebula-connectors/scope"
)

const base = "/v1/workspaces/workspace/collections/collection/connections/connection"
const runPath = base + "/runs/run/"

var invalid = errors.New("invalid local run request")

type service struct {
	scenario
	mu                                sync.Mutex
	input                             *json.Decoder
	decoder                           *protocol.Decoder
	catalog                           *catalog.Catalog
	filter                            scope.Filter
	bearer                            string
	inventory, live, started, sealed  bool
	sequence                          protocol.Integer
	checkpoint                        object
	events, operations, checks, files []object
}

func (s *service) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+s.bearer {
		w.WriteHeader(401)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, protocol.MaxBatchBytes))
	if err != nil {
		w.WriteHeader(413)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	reply, err := s.handle(w, r, data)
	if err != nil {
		fmt.Fprintln(os.Stderr, r.URL.Path, err)
		w.WriteHeader(400)
		return
	}
	if reply != nil {
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		enc.Encode(reply)
	}
}

func (s *service) handle(w http.ResponseWriter, r *http.Request, data []byte) (any, error) {
	path := r.URL.Path
	if path == base && r.Method == "GET" {
		return object{"id": "connection", "tenant_id": "tenant",
			"workspace_id": "workspace", "collection_id": "collection",
			"provider": s.Provider, "authority": s.Authority, "config": s.Config, "scope": s.Scope,
			"scope_revision":      1,
			"credential_revision": 1, "authorization_revision": 1, "fence": 1,
			"mode": "hosted", "credential_mode": "managed", "state": "active", "recurring": s.Recurring}, nil
	}
	if r.Method != "POST" || s.sealed {
		return nil, invalid
	}
	if s.started && path == runPath+"batches" {
		return s.accept(data)
	}
	var req object
	if err := protocol.DecodeControl(bytes.NewReader(data), &req); err != nil {
		return nil, err
	}
	lease := object{"lease_until": "2099-01-01T00:00:00Z", "lease_remaining_ms": 120000}
	if path == base+"/runs" && !s.started && req["id"] == "run" && req["scan_id"] == "scan" && req["complete_inventory"] == s.inventory {
		s.started = true
		return object{"id": "run", "scan_id": "scan", "fence": 1,
			"scope_revision":      1,
			"credential_revision": 1, "authorization_revision": 1,
			"lease_until": lease["lease_until"], "lease_remaining_ms": lease["lease_remaining_ms"],
			"next_sequence": 0, "cursor": s.checkpoint, "state": "running",
			"limits": protocol.V1Limits()}, nil
	}
	if !s.started || req["fence"] != json.Number("1") {
		return nil, invalid
	}
	switch path {
	case runPath + "renew":
		return lease, nil
	case runPath + "complete":
		if s.inventory || s.sequence == 0 || req["next_sequence"] != json.Number(fmt.Sprint(s.sequence)) {
			return nil, invalid
		}
		s.sealed = true
		return object{"state": "sealed"}, nil
	case runPath + "source-eligibility":
		name, ok := req["filename"].(string)
		if !ok {
			return nil, invalid
		}
		s.checks = append(s.checks, req)
		if reply, ok := s.Eligibility[name]; ok {
			return reply, nil
		}
		limit := 196608
		if s.live {
			limit = 64 << 20
		}
		return object{"eligible": true, "max_bytes": limit, "reason": nil}, nil
	case runPath + "requests", runPath + "transfers":
		return s.provider(w, r, req, strings.HasSuffix(path, "/transfers"))
	}
	return nil, invalid
}

func (s *service) accept(data []byte) (any, error) {
	batch, err := s.decoder.Decode(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	last := len(batch.Events) - 1
	if batch.Fence != 1 || batch.Sequence != s.sequence || last < 0 {
		return nil, invalid
	}
	checkpoint, ok := batch.Events[last].(*protocol.Checkpoint)
	if !ok {
		return nil, invalid
	}
	sealed := false
	for i, event := range batch.Events[:last] {
		switch e := event.(type) {
		case *protocol.Checkpoint:
			return nil, invalid
		case *protocol.SnapshotComplete:
			if !s.inventory || i != last-1 || e.ScanID != "scan" || e.ScopeRevision != 1 {
				return nil, invalid
			}
			sealed = true
		case *protocol.ItemObserved:
			selection, reason := s.filter.Select(e.Metadata)
			if e.Selection != selection || selection != "selected" && e.Reason != reason {
				return nil, errors.New("observation disagrees with scope")
			}
		}
	}
	// Keep the submitted wire representation, including optional fields.
	var wire struct{ Events []object }
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err = d.Decode(&wire); err != nil {
		return nil, err
	}
	changes := []any{}
	for _, e := range wire.Events {
		if id, ok := e["change_id"]; ok {
			changes = append(changes, id)
		}
	}
	s.events = append(s.events, wire.Events...)
	s.checkpoint = checkpoint.Cursor
	s.sequence++
	s.sealed = sealed
	return object{"batch_id": batch.BatchID, "sequence": batch.Sequence, "fence": 1, "sha256": digest(data), "changes": changes}, nil
}
