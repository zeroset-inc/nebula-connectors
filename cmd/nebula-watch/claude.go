package main

import (
	"encoding/json"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const claudeHarness = "claude_code"

// claudeFiles lists session transcripts. Subagents keep theirs in a directory
// below the session's, or in older versions beside it as agent-*.jsonl.
func claudeFiles(root string) ([]string, error) {
	found, err := filepath.Glob(filepath.Join(root, "projects", "*", "*.jsonl"))
	files := found[:0]
	for _, path := range found {
		if !strings.HasPrefix(filepath.Base(path), "agent-") {
			files = append(files, path)
		}
	}
	return files, err
}

// claudeRecord holds the fields used from an undocumented format that changes
// between versions, so a record of any other shape is skipped, not fatal.
type claudeRecord struct {
	Type       string    `json:"type"`
	UUID       string    `json:"uuid"`
	SessionID  string    `json:"sessionId"`
	Timestamp  time.Time `json:"timestamp"`
	CWD        string    `json:"cwd"`
	GitBranch  string    `json:"gitBranch"`
	Version    string    `json:"version"`
	Sidechain  bool      `json:"isSidechain"`
	Meta       bool      `json:"isMeta"`
	Compaction bool      `json:"isCompactSummary"`
	APIError   bool      `json:"isApiErrorMessage"`
	Origin     struct {
		Kind string `json:"kind"`
	} `json:"origin"`
	Message struct {
		Model      string          `json:"model"`
		StopReason string          `json:"stop_reason"`
		Content    json.RawMessage `json:"content"`
	} `json:"message"`
	Attachment struct {
		Type   string          `json:"type"`
		Prompt json.RawMessage `json:"prompt"`
	} `json:"attachment"`
}

type claudeBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
	Name string `json:"name"`
}

func claudeBlocks(raw json.RawMessage) []claudeBlock {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return []claudeBlock{{Type: "text", Text: text}}
	}
	var blocks []claudeBlock
	if json.Unmarshal(raw, &blocks) != nil {
		return nil
	}
	return blocks
}

var (
	reminder    = regexp.MustCompile(`(?s)<system-reminder>.*?</system-reminder>`)
	commandName = regexp.MustCompile(`(?s)<command-name>(.*?)</command-name>`)
	commandArgs = regexp.MustCompile(`(?s)<command-args>(.*?)</command-args>`)
)

// claudePrompt returns what the person typed, or false for a record the
// harness wrote as the user, such as a tool result or a command's output.
func claudePrompt(raw json.RawMessage) (string, bool) {
	var parts []string
	blocks := claudeBlocks(raw)
	for _, block := range blocks {
		switch block.Type {
		case "tool_result":
			return "", false
		case "text":
			parts = append(parts, block.Text)
		case "image", "document":
			parts = append(parts, "["+block.Type+"]")
		}
	}
	text := strings.TrimSpace(reminder.ReplaceAllString(strings.Join(parts, "\n"), ""))
	if name := commandName.FindStringSubmatch(text); name != nil && strings.HasPrefix(text, "<command-") {
		command := name[1]
		if args := commandArgs.FindStringSubmatch(text); args != nil {
			command += " " + args[1]
		}
		return strings.TrimSpace(command), true
	}
	for _, prefix := range []string{"<local-command-", "<bash-"} {
		if strings.HasPrefix(text, prefix) {
			return "", false
		}
	}
	return text, text != ""
}

// claudeSession folds one transcript's records into turns.
type claudeSession struct {
	turn   *Turn
	prompt string
	seen   map[string]bool
}

// add applies one line. It returns true when the line starts a new turn, which
// replaces s.turn, and an error when the line is not a JSON record.
func (s *claudeSession) add(line []byte) (bool, error) {
	var r claudeRecord
	if err := json.Unmarshal(line, &r); err != nil {
		return false, err
	}
	if r.Sidechain || r.Meta || r.Compaction {
		return false, nil
	}
	switch r.Type {
	case "user":
		return s.user(r), nil
	case "assistant":
		s.assistant(r)
	case "attachment":
		// A prompt typed while the agent works joins the turn under way.
		if r.Attachment.Type == "queued_command" && s.turn != nil && human(r) {
			if text, ok := claudePrompt(r.Attachment.Prompt); ok && !strings.HasPrefix(text, "<task-notification>") {
				s.turn.Messages = append(s.turn.Messages, Message{"user", text})
				s.touch(r)
			}
		}
	}
	return false, nil
}

func human(r claudeRecord) bool { return r.Origin.Kind == "" || r.Origin.Kind == "human" }

func (s *claudeSession) user(r claudeRecord) bool {
	text, ok := claudePrompt(r.Message.Content)
	if !ok {
		if s.turn != nil {
			s.touch(r)
		}
		return false
	}
	if strings.HasPrefix(text, "[Request interrupted by user") {
		if s.turn != nil {
			s.turn.Status = statusInterrupted
			s.touch(r)
		}
		return false
	}
	if r.UUID == "" || r.UUID == s.prompt {
		return false
	}
	turn := &Turn{
		ID: digest(claudeHarness, r.SessionID, r.UUID), Harness: claudeHarness, HarnessVersion: r.Version,
		SessionID: r.SessionID, Status: statusInProgress, Trigger: "human",
		CWD: r.CWD, GitBranch: r.GitBranch, StartedAt: r.Timestamp, UpdatedAt: r.Timestamp,
	}
	switch {
	case !human(r):
		turn.Trigger = r.Origin.Kind
	case strings.HasPrefix(text, "<task-notification>"):
		turn.Trigger = "task_notification"
	default:
		turn.Messages = []Message{{"user", text}}
	}
	s.turn, s.prompt, s.seen = turn, r.UUID, map[string]bool{}
	return true
}

func (s *claudeSession) assistant(r claudeRecord) {
	if s.turn == nil || s.seen[r.UUID] {
		return
	}
	s.seen[r.UUID] = true
	s.touch(r)
	if r.APIError {
		s.turn.Status = statusFailed
		return
	}
	if r.Message.Model != "" && r.Message.Model != "<synthetic>" {
		s.turn.Model = r.Message.Model
	}
	for _, block := range claudeBlocks(r.Message.Content) {
		switch block.Type {
		case "text":
			if text := strings.TrimSpace(block.Text); text != "" {
				s.turn.Messages = append(s.turn.Messages, Message{"assistant", text})
			}
		case "tool_use":
			s.tool(block.Name)
		}
	}
	switch r.Message.StopReason {
	case "", "tool_use", "pause_turn":
		s.turn.Status = statusInProgress
	default:
		s.turn.Status = statusComplete
	}
}

func (s *claudeSession) tool(name string) {
	for i := range s.turn.Tools {
		if s.turn.Tools[i].Name == name {
			s.turn.Tools[i].Count++
			return
		}
	}
	s.turn.Tools = append(s.turn.Tools, Tool{name, 1})
}

func (s *claudeSession) touch(r claudeRecord) {
	if r.Timestamp.After(s.turn.UpdatedAt) {
		s.turn.UpdatedAt = r.Timestamp
	}
}
