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
var errEmit = errors.New("could not write a turn")

// state is what a restart needs. It holds positions and hashes, never text.
type state struct {
	Version int `json:"version"`
	// Since is when each project was first watched; earlier turns are not sent.
	Since map[string]time.Time `json:"since"`
	Files map[string]position  `json:"files"`
}

// position points at the start of a file's latest turn, so a restart rereads
// that turn whole and Sent tells whether it has changed.
type position struct {
	Offset int64  `json:"offset"`
	Sent   string `json:"sent,omitempty"`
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
	emit     func(Turn) error
	now      func() time.Time

	statePath string
	state     state
	tails     map[string]*tail
	ignored   map[string]bool
	malformed int
}

func newWatcher(root string, projects []string, statePath string, backfill bool) (*watcher, error) {
	w := &watcher{
		root: root, projects: projects, statePath: statePath, now: time.Now,
		state: state{Version: 1, Since: map[string]time.Time{}, Files: map[string]position{}},
		tails: map[string]*tail{}, ignored: map[string]bool{},
	}
	if statePath != "" {
		data, err := os.ReadFile(statePath)
		if err == nil {
			var saved state
			if json.Unmarshal(data, &saved) != nil || saved.Version != 1 || saved.Since == nil || saved.Files == nil {
				return nil, errors.New("unreadable state file: " + statePath)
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
		if w.ignored[path] {
			continue
		}
		// One unreadable or just-deleted file must not stop the others.
		err := w.follow(path, last)
		if err != nil && (errors.Is(err, errEmit) || !errors.As(err, new(*fs.PathError))) {
			return err
		}
	}
	return w.save()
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
		if last || settled || due {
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
	if err := w.emit(turn); err != nil {
		return errors.Join(errEmit, err)
	}
	t.Sent = turn.Revision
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
