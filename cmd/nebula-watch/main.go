// Command nebula-watch follows local Claude Code sessions as cleaned turns while
// they happen. It prints them, or with -collection stores them in Nebula.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "nebula-watch:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("nebula-watch", flag.ContinueOnError)
	var projects []string
	flags.Func("project", "directory whose sessions to watch; repeatable (default: the current directory)", func(path string) error {
		resolved, err := projectPaths(path)
		projects = append(projects, resolved...)
		return err
	})
	all := flags.Bool("all", false, "watch every project on this machine")
	backfill := flags.Bool("backfill", false, "include turns from before the watcher first ran")
	once := flags.Bool("once", false, "read what is there, then exit")
	text := flags.Bool("text", false, "print for reading instead of JSON lines")
	statePath := flags.String("state", "", "file that lets a restart continue where this run stopped (default with -collection: one per collection)")
	collection := flags.String("collection", "", "store turns in this Nebula collection, using the key in NEBULA_API_KEY")
	api := flags.String("api-url", "", "Nebula API to use instead of production; needs -auth-url")
	auth := flags.String("auth-url", "", "complete API key exchange URL that belongs to -api-url")
	root := flags.String("claude-dir", "", "Claude Code directory (default: $CLAUDE_CONFIG_DIR or ~/.claude)")
	interval := flags.Duration("interval", time.Second, "how often to look for new records")
	progress := flags.Duration("progress", 30*time.Second, "how often to send a turn that is still running; 0 waits for its end")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 || *interval <= 0 || *progress < 0 || *all && len(projects) > 0 ||
		*collection != "" && *text || *collection == "" && *api+*auth != "" {
		return errors.New("invalid arguments; see -help")
	}
	if *all {
		projects = []string{allProjects}
	} else if len(projects) == 0 {
		var err error
		if projects, err = projectPaths("."); err != nil {
			return err
		}
	}
	if *root == "" {
		*root = os.Getenv("CLAUDE_CONFIG_DIR")
	}
	if *root == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		*root = filepath.Join(home, ".claude")
	}
	if _, err := os.Stat(filepath.Join(*root, "projects")); err != nil {
		return fmt.Errorf("no Claude Code sessions: %w", err)
	}

	logf := func(format string, args ...any) { fmt.Fprintf(os.Stderr, "nebula-watch: "+format+"\n", args...) }
	var service *nebula
	destination := ""
	if *collection != "" {
		var err error
		if service, err = newNebula(*api, *auth, os.Getenv("NEBULA_API_KEY"), *collection); err != nil {
			return err
		}
		service.log, destination = logf, service.destination()
		if *statePath == "" {
			if *statePath, err = defaultState(destination); err != nil {
				return err
			}
		}
	}
	w, err := newWatcher(*root, projects, *statePath, destination, *backfill)
	if err != nil {
		return err
	}
	w.progress, w.log = *progress, logf
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetEscapeHTML(false)
	w.emit = func(turn Turn, _ int) error {
		if *text {
			_, err := fmt.Println(turn.text())
			return err
		}
		return encoder.Encode(turn)
	}
	if service != nil {
		w.progress, w.finished = 0, true
		w.emit = func(turn Turn, sent int) error { return service.store(ctx, turn, sent) }
	}
	defer func() {
		if w.malformed > 0 {
			logf("skipped %d unreadable records", w.malformed)
		}
	}()
	if *once {
		return drain(ctx, w)
	}
	logf("watching; press Ctrl-C to stop")
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()
	for {
		if err := w.poll(false); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// drain reads everything once, giving postponed turns a few more attempts.
func drain(ctx context.Context, w *watcher) error {
	for attempt := 0; ; attempt++ {
		if err := w.poll(true); err != nil {
			return err
		}
		due, waiting := w.pending()
		if !waiting {
			return nil
		}
		if attempt == 4 {
			return errors.New("some turns were not sent; run the same command again to send them")
		}
		select {
		case <-ctx.Done():
			return errors.New("stopped before every turn was sent; run the same command again to send them")
		case <-time.After(time.Until(due)):
		}
	}
}

// defaultState names one file per destination, so that sending to a second
// collection does not start from the first one's position.
func defaultState(destination string) (string, error) {
	root, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	directory := filepath.Join(root, "nebula-watch")
	return filepath.Join(directory, digest(destination)[:16]+".json"), os.MkdirAll(directory, 0o700)
}

// projectPaths returns the directory as given and with links resolved, since a
// transcript may record either.
func projectPaths(path string) ([]string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	resolved, err := filepath.EvalSymlinks(absolute)
	if err != nil {
		return nil, err
	}
	if resolved == absolute {
		return []string{absolute}, nil
	}
	return []string{absolute, resolved}, nil
}
