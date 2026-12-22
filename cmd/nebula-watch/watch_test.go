package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var start = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

type object = map[string]any

func record(kind, uuid string, content any, extra object) string {
	message := object{"content": content}
	r := object{"type": kind, "uuid": uuid, "sessionId": "s1", "cwd": "/work/app", "timestamp": start, "message": message}
	for key, value := range extra {
		if key == "stop_reason" || key == "model" {
			message[key] = value
		} else {
			r[key] = value
		}
	}
	data, _ := json.Marshal(r)
	return string(data) + "\n"
}

func reply(uuid, text, stop string) string {
	return record("assistant", uuid, []object{{"type": "text", "text": text}}, object{"stop_reason": stop, "model": "m"})
}

type fixture struct {
	*testing.T
	root, path, state string
	clock             time.Time
	turns             []Turn
}

func newFixture(t *testing.T) *fixture {
	root := t.TempDir()
	f := &fixture{T: t, root: root, path: filepath.Join(root, "projects", "-work-app", "s1.jsonl"),
		state: filepath.Join(root, "state.json"), clock: start}
	if err := os.MkdirAll(filepath.Dir(f.path), 0o700); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fixture) append(lines ...string) {
	f.Helper()
	file, err := os.OpenFile(f.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		f.Fatal(err)
	}
	defer file.Close()
	if _, err := file.WriteString(strings.Join(lines, "")); err != nil {
		f.Fatal(err)
	}
}

func (f *fixture) watch(backfill bool, projects ...string) *watcher {
	f.Helper()
	if projects == nil {
		projects = []string{"/work/app"}
	}
	w, err := newWatcher(f.root, projects, f.state, "", backfill)
	if err != nil {
		f.Fatal(err)
	}
	w.progress = 30 * time.Second
	w.now = func() time.Time { return f.clock }
	w.emit = func(turn Turn, _ int) error { f.turns = append(f.turns, turn); return nil }
	return w
}

// poll returns the turns that one poll sent.
func (f *fixture) poll(w *watcher) []Turn {
	f.Helper()
	f.turns = nil
	if err := w.poll(false); err != nil {
		f.Fatal(err)
	}
	return f.turns
}

func (f *fixture) want(turns []Turn, statuses ...string) {
	f.Helper()
	var got []string
	for _, turn := range turns {
		got = append(got, turn.Status)
	}
	if strings.Join(got, ",") != strings.Join(statuses, ",") {
		f.Fatalf("sent %v, want %v", got, statuses)
	}
}

func TestTurnStreamsAsItGrows(t *testing.T) {
	f := newFixture(t)
	w := f.watch(true)
	f.append(record("user", "u1", "fix it", nil))
	f.want(f.poll(w))
	f.clock = f.clock.Add(30 * time.Second)
	first := f.poll(w)
	f.want(first, statusInProgress)
	f.clock = f.clock.Add(time.Hour)
	f.want(f.poll(w))

	f.append(record("assistant", "a1", []object{{"type": "thinking", "thinking": "hidden"}, {"type": "tool_use", "name": "Bash", "input": object{"command": "hidden"}}}, object{"stop_reason": "tool_use"}),
		record("user", "r1", []object{{"type": "tool_result", "content": "hidden"}}, nil),
		reply("a2", "done", "end_turn"))
	f.want(f.poll(w))
	last := f.poll(w)
	f.want(last, statusComplete)
	if last[0].ID != first[0].ID || last[0].Revision == first[0].Revision {
		t.Fatal("a grown turn must keep its ID and change its revision")
	}
	encoded, _ := json.Marshal(last[0])
	if strings.Contains(string(encoded), "hidden") {
		t.Fatalf("reasoning or tool data was sent: %s", encoded)
	}
	if len(last[0].Messages) != 2 || last[0].Messages[1].Text != "done" || last[0].Tools[0] != (Tool{"Bash", 1}) {
		t.Fatalf("unexpected turn %+v", last[0])
	}
	f.want(f.poll(w))
}

func TestPartialAndMalformedLines(t *testing.T) {
	f := newFixture(t)
	w := f.watch(true)
	line := reply("a1", "done", "end_turn")
	f.append(record("user", "u1", "go", nil), "{broken}\n", `{"type":"new-kind","uuid":3}`+"\n", line[:20])
	f.want(f.poll(w))
	f.append(line[20:])
	f.poll(w)
	turns := f.poll(w)
	f.want(turns, statusComplete)
	if turns[0].Messages[1].Text != "done" || w.malformed != 2 {
		t.Fatalf("turn %+v, malformed %d", turns[0], w.malformed)
	}
}

func TestRestart(t *testing.T) {
	f := newFixture(t)
	w := f.watch(true)
	f.append(record("user", "u1", "one", nil), reply("a1", "done", "end_turn"), record("user", "u2", "two", nil))
	f.want(f.poll(w), statusComplete)

	f.append(reply("a2", "working", "tool_use"))
	w = f.watch(false)
	f.poll(w)
	f.append(reply("a3", "finished", "end_turn"))
	f.poll(w)
	turns := f.poll(w)
	f.want(turns, statusComplete)
	if len(turns[0].Messages) != 3 {
		t.Fatalf("restart lost part of the open turn: %+v", turns[0])
	}
	w = f.watch(false)
	f.poll(w)
	f.want(f.poll(w))
	data, _ := os.ReadFile(f.state)
	if strings.Contains(string(data), "finished") {
		t.Fatal("state holds transcript text")
	}
}

func TestFailedWriteIsSentAgain(t *testing.T) {
	f := newFixture(t)
	w := f.watch(true)
	f.append(record("user", "u1", "one", nil), reply("a1", "done", "end_turn"), record("user", "u2", "two", nil))
	w.emit = func(Turn, int) error { return &fs.PathError{Op: "write", Path: "stdout", Err: fs.ErrClosed} }
	if err := w.poll(false); !errors.Is(err, errEmit) {
		t.Fatalf("write failure was not reported: %v", err)
	}
	f.want(f.poll(f.watch(false)), statusComplete)
}

func TestHistoryAndProjectSelection(t *testing.T) {
	f := newFixture(t)
	f.append(record("user", "u1", "old", nil), reply("a1", "done", "end_turn"))
	w, err := newWatcher(f.root, []string{"/work/app"}, f.state, "", false)
	if err != nil {
		t.Fatal(err)
	}
	w.now = func() time.Time { return f.clock }
	w.emit = f.watch(false).emit
	f.poll(w)
	f.want(f.poll(w))
	f.append(record("user", "u2", "new", object{"timestamp": time.Now().Add(time.Hour)}), reply("a2", "done", "end_turn"))
	f.poll(w)
	f.want(f.poll(w), statusComplete)

	w = f.watch(true)
	f.want(f.poll(w), statusComplete)
	f.want(f.poll(w), statusComplete)

	for project, selected := range map[string]bool{"/work": true, "/": true, "*": true, "/work/ap": false, "/work/app/sub": false} {
		if _, got := f.watch(false, project).selected("/work/app"); got != selected {
			t.Errorf("project %s selected %v", project, got)
		}
	}
}

func TestPromptKinds(t *testing.T) {
	f := newFixture(t)
	w := f.watch(true)
	f.append(
		record("user", "u1", "<command-message>review</command-message>\n<command-name>/review</command-name>\n<command-args>main</command-args>", nil),
		record("user", "x1", "expanded skill text", object{"isMeta": true}),
		record("user", "x2", "summary", object{"isCompactSummary": true}),
		record("user", "x3", "subagent", object{"isSidechain": true}),
		record("user", "x4", "<local-command-stdout>output</local-command-stdout>", nil),
		record("user", "x5", "[Request interrupted by user]", nil),
		record("user", "u2", "<system-reminder>context</system-reminder>next", nil),
		record("assistant", "a1", []object{{"type": "text", "text": "API Error"}}, object{"isApiErrorMessage": true, "stop_reason": "stop_sequence"}),
		record("user", "u3", "task output", object{"origin": object{"kind": "task-notification"}}),
	)
	if err := w.poll(true); err != nil {
		t.Fatal(err)
	}
	f.want(f.turns, statusInterrupted, statusFailed, statusInProgress)
	for i, text := range []string{"/review main", "next"} {
		if m := f.turns[i].Messages; len(m) != 1 || m[0].Text != text {
			t.Errorf("turn %d has messages %v", i, m)
		}
	}
	if f.turns[2].Trigger != "task-notification" || len(f.turns[2].Messages) != 0 {
		t.Errorf("automated prompt sent as %+v", f.turns[2])
	}
}

func TestRedact(t *testing.T) {
	secret := strings.Repeat("aB3dE6gH", 5)
	for _, text := range []string{
		"sk-ant-api03-" + secret, "ghp_" + secret, "AKIA" + "ABCDEFGHIJKLMNOP", "Authorization: Bearer " + secret,
		"postgres://app:" + secret + "@db/x", `"client_secret": "` + secret + `"`, "DB_PASSWORD=" + secret,
		"-----BEGIN RSA PRIVATE KEY-----\n" + secret,
	} {
		got, count := redact(text)
		if count == 0 || strings.Contains(got, secret) || strings.Contains(got, "ABCDEFGHIJKLMNOP") {
			t.Errorf("%q became %q", text, got)
		}
	}
	for _, text := range []string{"the token is expired", "max_tokens: 4096", "password: $DB_PASSWORD", "see https://example.com:8080/a@b", "basic understanding"} {
		if got, count := redact(text); count != 0 {
			t.Errorf("%q became %q", text, got)
		}
	}
	turn := Turn{Messages: []Message{{"user", strings.Repeat("é", maxTurnText)}, {"assistant", "x"}}}.clean()
	if !turn.Truncated || len(turn.Messages[0].Text) > maxTurnText {
		t.Error("long turn was not bounded")
	}
}
