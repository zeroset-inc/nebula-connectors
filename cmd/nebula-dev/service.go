package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"

	"github.com/zeroset-inc/nebula-connectors/catalog"
	"github.com/zeroset-inc/nebula-connectors/protocol"
	"github.com/zeroset-inc/nebula-connectors/scope"
)

const base = "/v1/workspaces/workspace/collections/collection/connections/connection"
const runPath = base + "/runs/run/"

var invalid = errors.New("invalid local run request")

type fenced struct {
	Fence protocol.Integer `json:"fence"`
}

type transfer struct {
	ObjectID    string `json:"object_id"`
	Revision    string `json:"revision"`
	Filename    string `json:"filename"`
	ContentType string `json:"content_type"`
	UploadID    string `json:"upload_id"`
}

type service struct {
	scenario
	mu                                sync.Mutex
	decoder                           *protocol.Decoder
	catalog                           *catalog.Catalog
	filter                            scope.Filter
	bearer                            string
	inventory, live, started, sealed  bool
	sequence                          protocol.Integer
	checkpoint                        object
	events, operations, checks, files []object
	client                            *http.Client
	token                             string
	cursors                           map[string]issuedCursor
	capture                           scenario
	// sending keeps live provider requests to one at a time, so a capture replays in order.
	sending sync.Mutex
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
	if r.Method != "POST" || s.sealed || r.Header.Get("Content-Type") != "application/json" {
		return nil, invalid
	}
	if s.started && path == runPath+"batches" {
		return s.accept(data)
	}
	decode := func(target any) error { return protocol.DecodeControl(bytes.NewReader(data), target) }
	var req object
	if err := decode(&req); err != nil {
		return nil, err
	}
	lease := object{"lease_until": "2099-01-01T00:00:00Z", "lease_remaining_ms": 120000}
	if path == base+"/runs" && !s.started {
		var begin struct {
			ID                string `json:"id"`
			ScanID            string `json:"scan_id"`
			CompleteInventory bool   `json:"complete_inventory"`
		}
		if err := decode(&begin); err != nil || begin.ID != "run" || begin.ScanID != "scan" || begin.CompleteInventory != s.inventory {
			return nil, invalid
		}
		s.started = true
		return object{"id": "run", "scan_id": "scan", "fence": 1,
			"scope_revision":      1,
			"credential_revision": 1, "authorization_revision": 1,
			"lease_until": lease["lease_until"], "lease_remaining_ms": lease["lease_remaining_ms"],
			"next_sequence": 0, "cursor": s.checkpoint, "state": "running",
			"limits": protocol.V1Limits()}, nil
	}
	var fence fenced
	if !s.started || json.Unmarshal(data, &fence) != nil || fence.Fence != 1 {
		return nil, invalid
	}
	switch path {
	case runPath + "renew":
		if err := decode(&fence); err != nil {
			return nil, err
		}
		return lease, nil
	case runPath + "complete":
		var complete struct {
			fenced
			NextSequence protocol.Integer `json:"next_sequence"`
		}
		if err := decode(&complete); err != nil || s.inventory || s.sequence == 0 || complete.NextSequence != s.sequence {
			return nil, invalid
		}
		s.sealed = true
		return object{"state": "sealed"}, nil
	case runPath + "source-eligibility":
		var check struct {
			fenced
			Filename    *string `json:"filename"`
			ContentType string  `json:"content_type"`
			SizeBytes   *uint64 `json:"size_bytes"`
		}
		if err := decode(&check); err != nil || check.Filename == nil {
			return nil, invalid
		}
		reply, ok := s.Eligibility[*check.Filename]
		if !ok {
			limit := 196608
			if s.live {
				limit = catalog.MaxFileBytes
			}
			reply = object{"eligible": true, "max_bytes": limit, "reason": nil}
		}
		if s.live {
			s.capture.Eligibility[*check.Filename] = reply
		}
		s.checks = append(s.checks, object{"request": req, "reply": reply})
		return reply, nil
	case runPath + "requests":
		var request struct {
			fenced
			catalog.Request
		}
		if err := decode(&request); err != nil {
			return nil, err
		}
		return s.provider(r.Context(), w, req, request.Request, nil)
	case runPath + "transfers":
		var request struct {
			fenced
			catalog.Request
			transfer
		}
		if err := decode(&request); err != nil {
			return nil, err
		}
		return s.provider(r.Context(), w, req, request.Request, &request.transfer)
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
