// Package runlog keeps the log of every run (design B71, B72): an append-only file
// <data>/runs/<run id>/log with byte offsets, one writer while the run executes, and any number
// of followers that read from an offset, wait for the file to grow and learn when it ended.
// Nothing polls: a write or an end wakes the followers of that run (B1).
//
// A log keeps at most 16 MiB (B71): it is live for its first fifteen mebibytes, every byte
// written at once, because a failure must reach the caller at once. Output after that waits in a
// window of the last mebibyte, where a failing test prints its reason, and is written when the
// run ends, after a line that says how much was cut. The file only ever grows, so offsets stay
// valid.
package runlog

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/google/uuid"
)

// The cut of a long log (B71).
const (
	HeadBytes = 15 << 20
	TailBytes = 1 << 20
)

// Options configures the Logs; DataDirectory is required and absolute. Head and Tail override
// HeadBytes and TailBytes, for tests.
type Options struct {
	DataDirectory string
	Head          int
	Tail          int
}

// Logs are the logs of the runs under <data>/runs.
type Logs struct {
	directory string
	head      int
	tail      int
	mutex     sync.Mutex
	entries   map[uuid.UUID]*entry
}

// entry is the live state of one run's log while it has a writer or a follower.
type entry struct {
	size      int64
	writing   bool
	ended     bool
	followers int
	changed   chan struct{} // closed and replaced by every change
}

// New checks the options.
func New(options *Options) (*Logs, error) {
	if options == nil || !filepath.IsAbs(options.DataDirectory) {
		return nil, errors.New("runlog: Options needs an absolute DataDirectory")
	}
	logs := &Logs{directory: filepath.Join(options.DataDirectory, "runs"), head: HeadBytes, tail: TailBytes, entries: map[uuid.UUID]*entry{}}
	if options.Head > 0 {
		logs.head = options.Head
	}
	if options.Tail > 0 {
		logs.tail = options.Tail
	}
	return logs, nil
}

// Root is the directory of every run's directory.
func (l *Logs) Root() string { return l.directory }

// Directory is the run's directory, which holds its log and, while it runs, its workspace.
func (l *Logs) Directory(run uuid.UUID) string {
	return filepath.Join(l.directory, run.String())
}

// Path is the run's log file.
func (l *Logs) Path(run uuid.UUID) string {
	return filepath.Join(l.Directory(run), "log")
}

// Create opens the run's log for its one writer. A run executes once; a log left by an earlier
// attempt is appended to.
func (l *Logs) Create(run uuid.UUID) (*Writer, error) {
	if err := os.MkdirAll(l.Directory(run), 0o750); err != nil {
		return nil, fmt.Errorf("runlog: create the directory of run %s: %w", run, err)
	}
	file, err := os.OpenFile(l.Path(run), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return nil, fmt.Errorf("runlog: open the log of run %s: %w", run, err)
	}
	information, err := file.Stat()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("runlog: open the log of run %s: %w", run, err), file.Close())
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entryOf(run)
	current.writing, current.size = true, information.Size()
	return &Writer{logs: l, run: run, file: file, written: information.Size(), head: l.head, tail: newWindow(l.tail)}, nil
}

// End says the run reached a state it never leaves: its followers finish once its writer, if it
// has one, closed.
func (l *Logs) End(run uuid.UUID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current, found := l.entries[run]
	if !found {
		return
	}
	current.ended = true
	current.wake()
}

// Follow starts following the run's log. Close the follower when done.
func (l *Logs) Follow(run uuid.UUID) (*Follower, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entryOf(run)
	if !current.writing {
		information, err := os.Stat(l.Path(run))
		switch {
		case err == nil:
			current.size = information.Size()
		case !errors.Is(err, fs.ErrNotExist):
			l.release(run, current)
			return nil, fmt.Errorf("runlog: read the log of run %s: %w", run, err)
		}
	}
	current.followers++
	return &Follower{logs: l, run: run}, nil
}

// Bounds are the log's live head and kept tail in bytes (B71), part of the execution policy (B74).
func (l *Logs) Bounds() (head, tail int) {
	return l.head, l.tail
}

// Restore writes content as the whole log of an ended run whose log is missing or empty and has
// no writer, and answers whether it did: the log a server that stopped never wrote, made again
// from the record (B74). A log that has bytes or a writer is left as it is.
func (l *Logs) Restore(run uuid.UUID, content []byte) (bool, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entryOf(run)
	defer l.release(run, current)
	if current.writing {
		return false, nil
	}
	information, err := os.Stat(l.Path(run))
	switch {
	case err == nil && information.Size() > 0:
		return false, nil
	case err != nil && !errors.Is(err, fs.ErrNotExist):
		return false, fmt.Errorf("runlog: read the log of run %s: %w", run, err)
	}
	if err := os.MkdirAll(l.Directory(run), 0o750); err != nil {
		return false, fmt.Errorf("runlog: create the directory of run %s: %w", run, err)
	}
	file, err := os.OpenFile(l.Path(run), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return false, fmt.Errorf("runlog: restore the log of run %s: %w", run, err)
	}
	_, err = file.Write(content)
	if err = errors.Join(err, file.Close()); err != nil {
		return false, fmt.Errorf("runlog: restore the log of run %s: %w", run, err)
	}
	current.size = int64(len(content))
	current.wake()
	return true, nil
}

// Followed answers the runs whose logs have followers now.
func (l *Logs) Followed() []uuid.UUID {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	var followed []uuid.UUID
	for run, current := range l.entries {
		if current.followers > 0 {
			followed = append(followed, run)
		}
	}
	return followed
}

// entryOf answers the run's entry, created when missing; the caller holds the mutex.
func (l *Logs) entryOf(run uuid.UUID) *entry {
	current, found := l.entries[run]
	if !found {
		current = &entry{changed: make(chan struct{})}
		l.entries[run] = current
	}
	return current
}

// release forgets an entry that has neither writer nor follower; the caller holds the mutex.
func (l *Logs) release(run uuid.UUID, current *entry) {
	if !current.writing && current.followers == 0 {
		delete(l.entries, run)
	}
}

// grew records bytes appended by the writer.
func (l *Logs) grew(run uuid.UUID, size int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entries[run]
	current.size = size
	current.wake()
}

// closed records that the writer is done.
func (l *Logs) closed(run uuid.UUID, size int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entries[run]
	current.size, current.writing = size, false
	current.wake()
	l.release(run, current)
}

func (e *entry) wake() {
	close(e.changed)
	e.changed = make(chan struct{})
}
