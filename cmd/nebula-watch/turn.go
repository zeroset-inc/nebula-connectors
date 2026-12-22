package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// maxTurnText keeps a turn well inside the connector protocol's 1 MiB batch limit.
const maxTurnText = 256 << 10

const (
	statusInProgress  = "in_progress"
	statusComplete    = "complete"
	statusInterrupted = "interrupted"
	statusFailed      = "failed"
)

// Turn is one prompt and the work that answered it, in a form shared by every
// harness. A turn is sent again under the same ID when it grows, so a receiver
// upserts by ID and may ignore a Revision it already holds.
type Turn struct {
	Version        int       `json:"version"`
	ID             string    `json:"id"`
	Revision       string    `json:"revision"`
	Harness        string    `json:"harness"`
	HarnessVersion string    `json:"harness_version,omitempty"`
	SessionID      string    `json:"session_id"`
	Status         string    `json:"status"`
	Trigger        string    `json:"trigger"`
	CWD            string    `json:"cwd,omitempty"`
	GitBranch      string    `json:"git_branch,omitempty"`
	Model          string    `json:"model,omitempty"`
	StartedAt      time.Time `json:"started_at"`
	UpdatedAt      time.Time `json:"updated_at"`
	Messages       []Message `json:"messages"`
	Tools          []Tool    `json:"tools,omitempty"`
	Redactions     int       `json:"redactions,omitempty"`
	Truncated      bool      `json:"truncated,omitempty"`
}

type Message struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

type Tool struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

// clean returns the copy that may leave the machine: redacted, then bounded,
// then stamped with a revision. Cutting first could split a secret so that no
// pattern recognizes what is left of it.
func (t Turn) clean() Turn {
	t.Version = 1
	budget := maxTurnText
	messages := make([]Message, 0, len(t.Messages))
	for _, m := range t.Messages {
		text, count := redact(m.Text)
		t.Redactions += count
		if len(text) > budget {
			t.Truncated = true
			text = cut(text, budget)
		}
		budget -= len(text)
		if text != "" {
			messages = append(messages, Message{m.Role, text})
		}
	}
	t.Messages = messages

	stamped := t
	stamped.Revision, stamped.UpdatedAt = "", time.Time{}
	encoded, _ := json.Marshal(stamped)
	t.Revision = digest(string(encoded))
	return t
}

func cut(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

// digest length-prefixes its parts so that neighbors cannot run together.
func digest(parts ...string) string {
	hash := sha256.New()
	for _, part := range parts {
		fmt.Fprintf(hash, "%d:%s", len(part), part)
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}

func (t Turn) text() string {
	var b strings.Builder
	fmt.Fprintf(&b, "── %s  %s  %s  %s", t.StartedAt.Local().Format("2006-01-02 15:04:05"), t.Harness, cut(t.SessionID+strings.Repeat(" ", 8), 8), t.Status)
	if t.Trigger != "human" {
		fmt.Fprintf(&b, "  (%s)", t.Trigger)
	}
	if t.Redactions > 0 {
		fmt.Fprintf(&b, "  %d redacted", t.Redactions)
	}
	b.WriteString("\n")
	for _, m := range t.Messages {
		fmt.Fprintf(&b, "[%s] %s\n", m.Role, m.Text)
	}
	for i, tool := range t.Tools {
		if i == 0 {
			b.WriteString("[tools]")
		}
		fmt.Fprintf(&b, " %s×%d", tool.Name, tool.Count)
	}
	// Transcripts can carry terminal escapes; printing them would run them.
	return strings.Map(func(r rune) rune {
		if r < ' ' && r != '\n' && r != '\t' || r >= 0x7f && r < 0xa0 {
			return -1
		}
		return r
	}, b.String()) + "\n"
}
