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
//
// A log is named by its run and a generation, a run's own by generation 1; the log of a build's
// or unit's assignment by the assignment and its fence, so what a taken-back agent wrote and what
// the next one writes are two files (B128). Whoever may still write a log claims it: the claim is
// its writer, and a copy's holds before its file opens.
package runlog

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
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
	// Write, nil outside tests, replaces the write of a journal (Logs.Journal), so that a test can
	// stop one half done, as a full disk does.
	Write func(file *os.File, data []byte) (int, error)
}

// Logs are the logs of the runs under <data>/runs.
type Logs struct {
	directory string
	// unplaced holds the files Place has not put into their place yet.
	unplaced string
	head     int
	tail     int
	sync     func(file *os.File) error
	write    func(file *os.File, data []byte) (int, error)
	made     func() // nil outside tests: called between a log's directory and its file
	mutex    sync.Mutex
	entries  map[logKey]*entry
	// pruning are the runs whose prune housekeeping announced and whose mark has not committed
	// yet, or has but is not settled: no follower starts and no end is admitted (B75).
	pruning map[uuid.UUID]bool
}

// logKey names one log: a run's and its generation, 1 for the run's own.
type logKey struct {
	run        uuid.UUID
	generation int64
}

func keyOf(run uuid.UUID, generation int64) logKey {
	return logKey{run: run, generation: max(generation, 1)}
}

// entry is the live state of one log while it has a writer or a follower.
type entry struct {
	size      int64
	writing   bool
	late      bool // its writer is waited for by nobody
	ended     bool
	followers int
	// pruned: housekeeping took the log (B75); its followers end and no new one starts while
	// the entry lives.
	pruned bool
	// parent is the run whose files hold this log beside others, a units run's assignment
	// log's: a prune of the parent takes it too (B75); the nil id without one.
	parent   uuid.UUID
	changed  chan struct{} // closed and replaced by every change
	released chan struct{} // closed once the writer is gone, nil before the first
	// placing closes once the log that is coming into its place is there or dropped (Place), nil
	// while none is.
	placing chan struct{}
}

// ErrPruned is a log housekeeping announced it takes (B75): its followers end with it, until the
// record says whether the mark committed.
var ErrPruned = errors.New("runlog: the log is being pruned")

// New checks the options.
func New(options *Options) (*Logs, error) {
	if options == nil || !filepath.IsAbs(options.DataDirectory) {
		return nil, errors.New("runlog: Options needs an absolute DataDirectory")
	}
	logs := &Logs{directory: filepath.Join(options.DataDirectory, "runs"), unplaced: filepath.Join(options.DataDirectory, unplaced), head: HeadBytes, tail: TailBytes, entries: map[logKey]*entry{}, pruning: map[uuid.UUID]bool{}}
	if options.Head > 0 {
		logs.head = options.Head
	}
	if options.Tail > 0 {
		logs.tail = options.Tail
	}
	logs.write = options.Write
	if logs.write == nil {
		logs.write = (*os.File).Write
	}
	logs.sync = options.Sync
	if logs.sync == nil {
		logs.sync = (*os.File).Sync
	}
	// what a process that died in Place left: nobody writes a log yet
	if err := os.RemoveAll(logs.unplaced); err != nil {
		return nil, fmt.Errorf("runlog: remove the logs left unplaced: %w", err)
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
	return l.PathOf(run, 1)
}

// PathOf is the file of one generation of a log: log, above the first log.<generation>.
func (l *Logs) PathOf(run uuid.UUID, generation int64) string {
	return l.path(keyOf(run, generation))
}

func (l *Logs) path(key logKey) string {
	name := "log"
	if key.generation > 1 {
		name += "." + strconv.FormatInt(key.generation, 10)
	}
	return filepath.Join(l.Directory(key.run), name)
}

// Create opens the run's log for its one writer: ErrWriting while another writer has it open. A
// run executes once; a log left by an earlier attempt is appended to.
func (l *Logs) Create(run uuid.UUID) (*Writer, error) {
	file, size, err := l.open(keyOf(run, 1))
	if err != nil {
		return nil, err
	}
	writer := &Writer{logs: l, log: keyOf(run, 1), file: file, head: l.head, tail: newWindow(l.tail)}
	writer.written.Store(size)
	return writer, nil
}

// open opens a log for its one writer and answers its size.
func (l *Logs) open(key logKey) (*os.File, int64, error) {
	file, size, err := l.create(key)
	if err != nil {
		return nil, 0, err
	}
	if err := l.claim(key, size); err != nil {
		return nil, 0, errors.Join(err, file.Close())
	}
	return file, size, nil
}

// claim takes a log of size bytes for its one writer.
func (l *Logs) claim(key logKey, size int64) error {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entryOf(key)
	if current.writing {
		return fmt.Errorf("runlog: the log of run %s has a writer already: %w", key.run, ErrWriting)
	}
	current.writing, current.late, current.size, current.released = true, false, size, make(chan struct{})
	return nil
}

// createAttempts bounds how often a log's directory is made again when it went between its
// creation and the file's: an agent removes a run's empty directory once its last file is gone
// (B89), and a newer fence of the run may create its log in the same directory meanwhile.
const createAttempts = 3

// create makes the run's directory and opens a log for appending, making the directory again
// when it was removed in between; once the file is in it, the directory is no longer empty and
// no removal takes it. It answers the file's size.
func (l *Logs) create(key logKey) (*os.File, int64, error) {
	var err error
	for range createAttempts {
		if err = os.MkdirAll(l.Directory(key.run), 0o750); err != nil {
			return nil, 0, fmt.Errorf("runlog: create the directory of run %s: %w", key.run, err)
		}
		if l.made != nil {
			l.made()
		}
		var file *os.File
		file, err = os.OpenFile(l.path(key), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
		if err == nil {
			information, err := file.Stat()
			if err != nil {
				return nil, 0, errors.Join(fmt.Errorf("runlog: open the log of run %s: %w", key.run, err), file.Close())
			}
			return file, information.Size(), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			break
		}
	}
	return nil, 0, fmt.Errorf("runlog: open the log of run %s: %w", key.run, err)
}

// End says the run reached a state it never leaves: its followers finish once its writer, if it
// has one, closed.
func (l *Logs) End(run uuid.UUID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current, found := l.entries[keyOf(run, 1)]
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
	for _, current := range l.of(run) {
		current.pruned = true
		current.wake()
	}
}

// of are the entries a prune of run takes: its own and those followed under it; the caller holds
// the mutex.
func (l *Logs) of(run uuid.UUID) []*entry {
	var taken []*entry
	for key, current := range l.entries {
		if key.run == run || current.parent == run {
			taken = append(taken, current)
		}
	}
	return taken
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
	for _, current := range l.of(run) {
		current.pruned = false
	}
}

// Follow starts following the run's log; ErrPruned while a prune of it is announced and not
// settled (after that the record refuses a pruned run's followers). Close the follower when
// done.
func (l *Logs) Follow(run uuid.UUID) (*Follower, error) {
	return l.FollowUnder(run, 1, uuid.Nil)
}

// FollowUnder is Follow of one generation of a log whose files are parent's too (an
// assignment's of a units run): an announced prune of parent ends the follower as one of its own
// log would.
func (l *Logs) FollowUnder(run uuid.UUID, generation int64, parent uuid.UUID) (*Follower, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.pruning[run] || l.pruning[parent] {
		return nil, fmt.Errorf("runlog: the log of run %s: %w", run, ErrPruned)
	}
	key := keyOf(run, generation)
	current := l.entryOf(key)
	if parent != uuid.Nil {
		current.parent = parent
	}
	if !current.writing {
		size, err := l.sizeOf(key)
		if err != nil {
			l.release(key, current)
			return nil, err
		}
		current.size = size
	}
	current.followers++
	return &Follower{logs: l, log: key, entry: current}, nil
}

// sizeOf is the size of a log's file, 0 without one.
func (l *Logs) sizeOf(key logKey) (int64, error) {
	information, err := os.Stat(l.path(key))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("runlog: read the log of run %s: %w", key.run, err)
	}
	return information.Size(), nil
}

// Look is what one hold of the logs' lock says of a log: its size, whether a writer claims it,
// and what closes when it next changes and when that claim goes, nil where neither comes without
// a claim.
type Look struct {
	Size     int64
	Claimed  bool
	Changed  <-chan struct{}
	Released <-chan struct{}
}

// Look answers how a log of parent's files stands now; ErrPruned while a prune is announced.
// Asked after the record said no more may come, a log nobody claims has its final size (B128): a
// claim that is gone then does not come again, so its file is read outside the lock.
func (l *Logs) Look(run uuid.UUID, generation int64, parent uuid.UUID) (Look, error) {
	key := keyOf(run, generation)
	look, err := l.held(key, parent)
	if err != nil || look.Claimed {
		return look, err
	}
	look.Size, err = l.sizeOf(key)
	return look, err
}

// held is what the lock says of a log, its size only if somebody claims it.
func (l *Logs) held(key logKey, parent uuid.UUID) (Look, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current := l.entries[key]
	if l.pruning[key.run] || l.pruning[parent] || current != nil && current.pruned {
		return Look{}, fmt.Errorf("runlog: the log of run %s: %w", key.run, ErrPruned)
	}
	if current == nil {
		return Look{}, nil
	}
	look := Look{Claimed: current.writing && !current.late, Changed: current.changed}
	if look.Claimed {
		look.Size, look.Released = current.size, current.released
	}
	return look, nil
}

// late takes the claim off a log whose writer stays.
func (l *Logs) late(key logKey) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if current, found := l.entries[key]; found && current.writing && !current.late {
		current.late = true
		close(current.released)
		current.wake()
	}
}

// awaited gives the log of a writer that stays its claim back.
func (l *Logs) awaited(key logKey) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if current, found := l.entries[key]; found && current.writing && current.late {
		current.late, current.released = false, make(chan struct{})
		current.wake()
	}
}

// Wake wakes what waits on the run's log: the record says more of it.
func (l *Logs) Wake(run uuid.UUID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if current, found := l.entries[keyOf(run, 1)]; found {
		current.wake()
	}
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
	for key, current := range l.entries {
		if current.followers > 0 {
			followed = append(followed, key.run)
		}
	}
	return followed
}

// entryOf answers the log's entry, created when missing; the caller holds the mutex.
func (l *Logs) entryOf(key logKey) *entry {
	current, found := l.entries[key]
	if !found {
		current = &entry{changed: make(chan struct{})}
		l.entries[key] = current
	}
	return current
}

// release forgets an entry that has neither writer nor follower; the caller holds the mutex.
func (l *Logs) release(key logKey, current *entry) {
	if !current.writing && current.followers == 0 && current.placing == nil && l.entries[key] == current {
		delete(l.entries, key)
	}
}

// grew records bytes appended by the writer.
func (l *Logs) grew(key logKey, size int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current, found := l.entries[key]
	if !found {
		return // no follower, and the writer's entry is gone: nobody waits for the size
	}
	current.size = size
	current.wake()
}

// closed records that the writer is done.
func (l *Logs) closed(key logKey, size int64) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current, found := l.entries[key]
	if !found || !current.writing {
		return
	}
	current.size, current.writing = size, false
	if !current.late {
		close(current.released)
	}
	current.wake()
	l.release(key, current)
}

func (e *entry) wake() {
	close(e.changed)
	e.changed = make(chan struct{})
}

// FileSize is the size of the file of one generation of a log, 0 without one, whatever its writer
// has counted.
func (l *Logs) FileSize(run uuid.UUID, generation int64) (int64, error) {
	return l.sizeOf(keyOf(run, generation))
}
