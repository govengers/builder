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
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/google/uuid"
)

// The cut of a long log (B71).
const (
	HeadBytes = 15 << 20
	TailBytes = 1 << 20
)

// Options configures the Logs; DataDirectory is required and absolute. Head and Tail override
// HeadBytes and TailBytes, for tests. Sync, nil outside tests, replaces the file's sync of a
// durable close (Writer.CloseDurably) and sees the file it syncs.
type Options struct {
	DataDirectory string
	Head          int
	Tail          int
	Sync          func(file *os.File) error
}

// Logs are the logs of the runs under <data>/runs.
type Logs struct {
	directory string
	head      int
	tail      int
	sync      func(file *os.File) error
	made      func() // nil outside tests: called between a log's directory and its file
	mutex     sync.Mutex
	entries   map[uuid.UUID]*entry
	// pruning are the runs whose prune housekeeping announced and whose mark has not committed
	// yet, or has but is not settled: no follower starts and no end is admitted (B75).
	pruning map[uuid.UUID]bool
}

// entry is the live state of one run's log while it has a writer or a follower.
type entry struct {
	size      int64
	writing   bool
	ended     bool
	followers int
	// pruned: housekeeping took the log (B75); its followers end and no new one starts while
	// the entry lives.
	pruned  bool
	changed chan struct{} // closed and replaced by every change
}

// ErrPruned is a log housekeeping announced it takes (B75): its followers end with it, until the
// record says whether the mark committed.
var ErrPruned = errors.New("runlog: the log is being pruned")

// New checks the options.
func New(options *Options) (*Logs, error) {
	if options == nil || !filepath.IsAbs(options.DataDirectory) {
		return nil, errors.New("runlog: Options needs an absolute DataDirectory")
	}
	logs := &Logs{directory: filepath.Join(options.DataDirectory, "runs"), head: HeadBytes, tail: TailBytes, entries: map[uuid.UUID]*entry{}, pruning: map[uuid.UUID]bool{}}
	if options.Head > 0 {
		logs.head = options.Head
	}
	if options.Tail > 0 {
		logs.tail = options.Tail
	}
	logs.sync = options.Sync
	if logs.sync == nil {
		logs.sync = (*os.File).Sync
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

// Create opens the run's log for its one writer: ErrWriting while another writer has it open. A
// run executes once; a log left by an earlier attempt is appended to.
func (l *Logs) Create(run uuid.UUID) (*Writer, error) {
	file, size, err := l.open(run)
	if err != nil {
		return nil, err
	}
	writer := &Writer{logs: l, run: run, file: file, head: l.head, tail: newWindow(l.tail)}
	writer.written.Store(size)
	return writer, nil
}

// open opens the run's log for its one writer and answers its size.
func (l *Logs) open(run uuid.UUID) (*os.File, int64, error) {
	file, err := l.create(run)
	if err != nil {
		return nil, 0, err
	}
	information, err := file.Stat()
	if err != nil {
		return nil, 0, errors.Join(fmt.Errorf("runlog: open the log of run %s: %w", run, err), file.Close())
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entryOf(run)
	if current.writing {
		return nil, 0, errors.Join(fmt.Errorf("runlog: the log of run %s has a writer already: %w", run, ErrWriting), file.Close())
	}
	current.writing, current.size = true, information.Size()
	return file, information.Size(), nil
}

// createAttempts bounds how often a log's directory is made again when it went between its
// creation and the file's: an agent removes a run's empty directory once its last file is gone
// (B89), and a newer fence of the run may create its log in the same directory meanwhile.
const createAttempts = 3

// create makes the run's directory and opens its log for appending, making the directory again
// when it was removed in between; once the file is in it, the directory is no longer empty and
// no removal takes it.
func (l *Logs) create(run uuid.UUID) (*os.File, error) {
	var err error
	for range createAttempts {
		if err = os.MkdirAll(l.Directory(run), 0o750); err != nil {
			return nil, fmt.Errorf("runlog: create the directory of run %s: %w", run, err)
		}
		if l.made != nil {
			l.made()
		}
		var file *os.File
		file, err = os.OpenFile(l.Path(run), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			break
		}
	}
	return nil, fmt.Errorf("runlog: open the log of run %s: %w", run, err)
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

// Prune announces that housekeeping takes the run's log (B75), before the mark in the record
// commits: every follower ends with ErrPruned, no follower starts and no end is admitted until
// Settle (the mark committed, and the record refuses followers from then on) or Unprune (it did
// not).
func (l *Logs) Prune(run uuid.UUID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.pruning[run] = true
	if current, found := l.entries[run]; found {
		current.pruned = true
		current.wake()
	}
}

// Pending answers the runs whose prune is announced and neither settled nor withdrawn: the record
// decides them (B75).
func (l *Logs) Pending() []uuid.UUID {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return slices.Collect(maps.Keys(l.pruning))
}

// Settle ends the announcement of a prune whose mark committed: the record refuses the run's
// new followers now; the followers the prune ended stay ended.
func (l *Logs) Settle(run uuid.UUID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.pruning, run)
}

// Unprune withdraws the announcement of a prune whose mark did not commit: the log is served
// again.
func (l *Logs) Unprune(run uuid.UUID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.pruning, run)
	if current, found := l.entries[run]; found {
		current.pruned = false
	}
}

// Follow starts following the run's log; ErrPruned while a prune of it is announced and not
// settled (after that the record refuses a pruned run's followers). Close the follower when
// done.
func (l *Logs) Follow(run uuid.UUID) (*Follower, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.pruning[run] {
		return nil, fmt.Errorf("runlog: the log of run %s: %w", run, ErrPruned)
	}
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
	current, found := l.entries[run]
	if !found {
		return // no follower, and the writer's entry is gone: nobody waits for the size
	}
	current.size = size
	current.wake()
}

// closed records that the writer is done.
func (l *Logs) closed(run uuid.UUID, size int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current, found := l.entries[run]
	if !found {
		return
	}
	current.size, current.writing = size, false
	current.wake()
	l.release(run, current)
}

func (e *entry) wake() {
	close(e.changed)
	e.changed = make(chan struct{})
}
