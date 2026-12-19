// Command nebula-dev runs a connector against a single local connection.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/zeroset-inc/nebula-connectors/catalog"
	"github.com/zeroset-inc/nebula-connectors/protocol"
)

type object = map[string]any
type step struct {
	Operation string `json:"operation"`
	Arguments object `json:"arguments"`
	Reply     any    `json:"reply"`
}

type scenario struct {
	Provider    string         `json:"provider"`
	Authority   string         `json:"authority"`
	Scope       object         `json:"scope"`
	Config      object         `json:"config"`
	Recurring   bool           `json:"recurring"`
	Steps       []step         `json:"steps"`
	Transfers   map[string]any `json:"transfers"`
	Eligibility map[string]any `json:"eligibility"`
}

func digest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func load(provider string) (*catalog.Catalog, error) {
	data, err := os.ReadFile("nebula-connectors/policies/" + strings.ReplaceAll(provider, "_", "-") + "-v1.json")
	if err != nil {
		return nil, err
	}
	c, err := catalog.LoadCatalog(data, digest(data))
	if err != nil || c.Provider() != provider {
		return nil, catalog.ErrPolicy
	}
	return c, nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	var command []string
	usage := errors.New("nebula-dev FILE [--incremental RESULT] [-- COMMAND ...]")
	if i := slices.Index(args, "--"); i >= 0 {
		command, args = args[i+1:], args[:i]
		if len(command) == 0 {
			return usage
		}
	}
	if len(args) != 1 && (len(args) != 3 || args[1] != "--incremental") {
		return usage
	}
	s := &service{operations: []object{}, checks: []object{}, files: []object{},
		bearer: rand.Text(), inventory: len(args) == 1, live: args[0] == "--pipe", checkpoint: object{},
		scenario: scenario{Recurring: true, Config: object{}}}
	input := os.Stdin
	if !s.live {
		f, err := os.Open(args[0])
		if err != nil {
			return err
		}
		defer f.Close()
		input = f
	}
	s.input = json.NewDecoder(input)
	s.input.DisallowUnknownFields()
	s.input.UseNumber()
	if err := s.input.Decode(&s.scenario); err != nil {
		return err
	}
	if s.Provider == "" || strings.ContainsAny(s.Provider, "/\\") || strings.HasPrefix(s.Provider, "-") {
		return catalog.ErrPolicy
	}
	data, err := os.ReadFile("nebula-connector-sdk/schema/protocol-v1.json")
	if err != nil {
		return err
	}
	s.decoder, err = protocol.NewDecoder(data)
	if err != nil {
		return err
	}
	s.catalog, err = load(s.Provider)
	if err != nil && (s.live || len(command) == 0 || !errors.Is(err, os.ErrNotExist)) {
		return err
	}
	scopeJSON, err := json.Marshal(s.Scope)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(scopeJSON, &s.filter); err != nil {
		return err
	}
	if err = s.filter.Validate(s.Recurring, map[string]bool{"container": true, "content_type": true,
		"created_at": true, "modified_at": true}); err != nil {
		return err
	}
	connection := object{"provider": s.Provider, "authority": s.Authority, "scope": s.Scope, "config": s.Config, "recurring": s.Recurring}
	if !s.inventory {
		f, err := os.Open(args[2])
		if err != nil {
			return err
		}
		defer f.Close()
		var previous struct{ Connection, Checkpoint object }
		d := json.NewDecoder(f)
		d.UseNumber()
		if d.Decode(&previous) != nil || previous.Checkpoint == nil || !reflect.DeepEqual(previous.Connection, connection) {
			return errors.New("previous result must have the same connection and a checkpoint")
		}
		s.checkpoint = previous.Checkpoint
	}
	if len(command) == 0 {
		build := exec.Command("cargo", "build", "--quiet", "--locked", "--bin", "nebula-connector")
		build.Stderr = os.Stderr
		if err := build.Run(); err != nil {
			return err
		}
		command = []string{"cargo", "run", "--quiet", "--locked", "--bin", "nebula-connector", "--", s.Provider, "run"}
	}
	if err := s.launch(command); err != nil {
		return err
	}
	if !s.sealed {
		return errors.New("connector exited without sealing a checkpointed run")
	}
	if len(s.Steps) > 0 {
		return fmt.Errorf("unused step %d", len(s.operations)+1)
	}
	return json.NewEncoder(os.Stdout).Encode(object{"connection": connection, "state": "sealed", "checkpoint": s.checkpoint,
		"events": s.events, "operations": s.operations,
		"transfers": s.files, "eligibility": s.checks})
}

func (s *service) launch(command []string) error {
	server := httptest.NewServer(s)
	defer server.Close()
	file, err := os.CreateTemp("", "nebula-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	err = json.NewEncoder(file).Encode(object{"endpoint": server.URL,
		"workspace_id": "workspace", "collection_id": "collection", "connection_id": "connection",
		"run_id": "run", "scan_id": "scan",
		"complete_inventory": s.inventory, "bearer": s.bearer})
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	timeout := 30 * time.Second
	if s.live {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Env = append(os.Environ(), "CONNECTOR_RUN_FILE="+file.Name())
	cmd.Stderr = os.Stderr
	err = cmd.Run()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("connector exited with %w", err)
	}
	return nil
}
