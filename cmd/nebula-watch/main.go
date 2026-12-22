// Command nebula-watch prints Claude Code sessions as cleaned turns while they
// happen. It reads local transcripts and sends nothing over the network.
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
	statePath := flags.String("state", "", "file that lets a restart continue where this run stopped")
	root := flags.String("claude-dir", "", "Claude Code directory (default: $CLAUDE_CONFIG_DIR or ~/.claude)")
	interval := flags.Duration("interval", time.Second, "how often to look for new records")
	progress := flags.Duration("progress", 30*time.Second, "how often to send a turn that is still running; 0 waits for its end")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 || *interval <= 0 || *progress < 0 || *all && len(projects) > 0 {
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

	w, err := newWatcher(*root, projects, *statePath, *backfill)
	if err != nil {
		return err
	}
	w.progress = *progress
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetEscapeHTML(false)
	w.emit = func(turn Turn) error {
		if *text {
			_, err := fmt.Println(turn.text())
			return err
		}
		return encoder.Encode(turn)
	}
	defer func() {
		if w.malformed > 0 {
			fmt.Fprintf(os.Stderr, "nebula-watch: skipped %d unreadable records\n", w.malformed)
		}
	}()
	if *once {
		return w.poll(true)
	}
	fmt.Fprintln(os.Stderr, "nebula-watch: watching; press Ctrl-C to stop")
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
