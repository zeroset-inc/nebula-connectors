package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const allProjects = "*"

// errEmit stops the watcher before it saves a position past an unsent turn.
var errEmit = errors.New("could not send a turn")

// state is what a restart needs. It holds positions and hashes, never text.
type state struct {
	Version int `json:"version"`
	// Destination is where the turns went; empty when they were printed.
	Destination string `json:"destination,omitempty"`
	// Since is when each project was first watched; earlier turns are not sent.
	Since map[string]time.Time `json:"since"`
	Files map[string]position  `json:"files"`
}

// position points at the start of a file's latest turn, so a restart rereads
// that turn whole. Sent and Messages describe what was last sent of it.
type position struct {
	Offset   int64  `json:"offset"`
	Sent     string `json:"sent,omitempty"`
	Messages int    `json:"messages,omitempty"`
}

type tail struct {
	position
	since   time.Time
	read    int64
	session claudeSession
	changed time.Time
}

type watcher struct {
	root     string
	projects []string
	progress time.Duration
	// finished holds turns back until they end, for a receiver that cannot
	// replace what it was sent.
	finished bool
	// emit sends a turn, whose first messages the receiver may already have.
	emit func(turn Turn, sent int) error
	now  func() time.Time
	log  func(format string, args ...any)

	statePath string
	state     state
	tails     map[string]*tail
	ignored   map[string]bool
	malformed int

	failures int
	paused   time.Time
	held     map[string]time.Time
}

func newWatcher(root string, projects []string, statePath, destination string, backfill bool) (*watcher, error) {
	w := &watcher{
		root: root, projects: projects, statePath: statePath, now: time.Now,
		state: state{Version: 1, Destination: destination, Since: map[string]time.Time{}, Files: map[string]position{}},
		tails: map[string]*tail{}, ignored: map[string]bool{},
		held: map[string]time.Time{}, log: func(string, ...any) {},
	}
	if statePath != "" {
		data, err := os.ReadFile(statePath)
		if err == nil {
			var saved state
			if json.Unmarshal(data, &saved) != nil || saved.Version != 1 || saved.Since == nil || saved.Files == nil {
				return nil, errors.New("unreadable state file: " + statePath)
			}
			if saved.Destination != destination {
				return nil, errors.New("state file belongs to another destination: " + statePath)
			}
			w.state = saved
		} else if !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	for _, project := range projects {
		since, known := w.state.Since[project]
		switch {
		case backfill && known && !since.IsZero():
			// Offsets have moved past the history that is now wanted. Turns
			// already sent repeat with the same ID and revision.
			w.state.Files = map[string]position{}
			w.state.Since[project] = time.Time{}
		case !known && backfill:
			w.state.Since[project] = time.Time{}
		case !known:
			w.state.Since[project] = w.now().UTC()
		}
	}
	return w, w.save()
}

// poll reads what every selected transcript gained. When last is set it sends
// unfinished turns too, because no later poll will.
func (w *watcher) poll(last bool) error {
	files, err := claudeFiles(w.root)
	if err != nil {
		return err
	}
	for _, path := range files {
		if w.now().Before(w.paused) {
			break
		}
		if w.ignored[path] || w.now().Before(w.held[path]) {
			continue
		}
		// One unreadable or just-deleted file must not stop the others.
		err := w.follow(path, last)
		var later *deferred
		if errors.As(err, &later) {
			w.postpone(path, later)
			continue
		}
		delete(w.held, path)
		if err != nil && (errors.Is(err, errEmit) || !errors.As(err, new(*fs.PathError))) {
			return err
		}
	}
	return w.save()
}

// postpone keeps the position before the unsent turn and forgets what was read
// past it, so the next attempt reads and sends that turn again.
func (w *watcher) postpone(path string, cause *deferred) {
	w.state.Files[path] = w.tails[path].position
	delete(w.tails, path)
	wait := cause.after
	if cause.all {
		w.failures++
		wait = max(wait, min(time.Second<<min(w.failures-1, 6), time.Minute))
		w.paused = w.now().Add(wait)
	}
	w.held[path] = w.now().Add(wait)
	w.log("%s; trying again in %s", cause.reason, wait)
}

// pending returns when the next postponed turn is due, or false without one.
func (w *watcher) pending() (time.Time, bool) {
	var next time.Time
	for _, due := range w.held {
		if next.IsZero() || due.Before(next) {
			next = due
		}
	}
	if next.Before(w.paused) {
		next = w.paused
	}
	return next, len(w.held) > 0
}

func (w *watcher) follow(path string, last bool) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	t := w.tails[path]
	if t == nil {
		cwd, err := firstCWD(file)
		if err != nil || cwd == "" {
			return err
		}
		since, selected := w.selected(cwd)
		if !selected {
			w.ignored[path] = true
			return nil
		}
		t = &tail{position: w.state.Files[path], since: since}
		t.read = t.Offset
		w.tails[path] = t
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() < t.read {
		*t = tail{since: t.since}
	}
	grew := false
	if info.Size() > t.read {
		if grew, err = w.readLines(file, t); err != nil {
			return err
		}
	}
	// A reply's blocks arrive as separate lines that all carry its stop reason,
	// so a finished turn waits for a poll that finds nothing new.
	turn := t.session.turn
	if turn != nil {
		settled := turn.Status != statusInProgress && !grew
		due := w.progress > 0 && !t.changed.IsZero() && w.now().Sub(t.changed) >= w.progress
		if settled || due || last && (!w.finished || turn.Status != statusInProgress) {
			if err := w.send(t); err != nil {
				return err
			}
		}
	}
	w.state.Files[path] = t.position
	return nil
}

// readLines consumes complete lines and leaves a partly written one for later.
func (w *watcher) readLines(file *os.File, t *tail) (bool, error) {
	if _, err := file.Seek(t.read, io.SeekStart); err != nil {
		return false, err
	}
	reader, grew := bufio.NewReaderSize(file, 1<<20), false
	for {
		line, err := reader.ReadBytes('\n')
		if err == io.EOF {
			return grew, nil
		}
		if err != nil {
			return grew, err
		}
		start := t.read
		previous := t.session
		started := false
		if len(bytes.TrimSpace(line)) > 0 {
			if started, err = t.session.add(line); err != nil {
				w.malformed++
			}
		}
		if started {
			if previous.turn != nil {
				if previous.turn.Status == statusInProgress {
					previous.turn.Status = statusInterrupted
				}
				closing := *t
				closing.session = previous
				if err := w.send(&closing); err != nil {
					return grew, err
				}
			}
			// After a restart the first turn read is the one Sent describes.
			if start != t.Offset {
				t.position = position{Offset: start}
			}
			t.changed = time.Time{}
		}
		t.read += int64(len(line))
		grew = true
		if t.changed.IsZero() {
			t.changed = w.now()
		}
	}
}

func (w *watcher) send(t *tail) error {
	t.changed = time.Time{}
	if t.session.turn.StartedAt.Before(t.since) {
		return nil
	}
	turn := t.session.turn.clean()
	if turn.Revision == t.Sent {
		return nil
	}
	if err := w.emit(turn, t.Messages); err != nil {
		return errors.Join(errEmit, err)
	}
	w.failures = 0
	t.Sent, t.Messages = turn.Revision, len(turn.Messages)
	return nil
}

func (w *watcher) selected(cwd string) (time.Time, bool) {
	var since time.Time
	found := false
	for _, project := range w.projects {
		if project == allProjects || cwd == project || strings.HasPrefix(cwd, strings.TrimSuffix(project, string(filepath.Separator))+string(filepath.Separator)) {
			if start := w.state.Since[project]; !found || start.Before(since) {
				since, found = start, true
			}
		}
	}
	return since, found
}

// firstCWD finds where the session started. The transcript's directory name
// also encodes it, but maps different paths to the same name.
func firstCWD(file *os.File) (string, error) {
	reader := bufio.NewReader(file)
	for {
		line, err := reader.ReadBytes('\n')
		if err == io.EOF {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		var record struct {
			CWD string `json:"cwd"`
		}
		if json.Unmarshal(line, &record) == nil && record.CWD != "" {
			return filepath.Clean(record.CWD), nil
		}
	}
}

func (w *watcher) save() error {
	if w.statePath == "" {
		return nil
	}
	data, err := json.Marshal(w.state)
	if err != nil {
		return err
	}
	if current, err := os.ReadFile(w.statePath); err == nil && bytes.Equal(current, data) {
		return nil
	}
	temporary, err := os.CreateTemp(filepath.Dir(w.statePath), ".nebula-watch-*")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	_, err = temporary.Write(data)
	if err = errors.Join(err, temporary.Close()); err != nil {
		return err
	}
	return os.Rename(temporary.Name(), w.statePath)
}
