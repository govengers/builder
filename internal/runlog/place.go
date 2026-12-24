package runlog

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/google/uuid"
)

// unplaced is the directory, beside the runs' on the same file system, of the files a log is
// written to before it takes its place. Its own, so that a start finds what a process that died in
// Place left without reading every run's directory.
const unplaced = "unplaced"

// Place is the one way a log the server writes itself, a split or units run's, comes into its
// place, taken from another server or written anew from the record (B163). content collects the
// whole of it while no file is held; it goes into a file of its own, is synced and closed,
// takes the log's place by rename, and the run's directory is synced; only then the followers hear of
// it. It runs once per run at a time: who comes meanwhile waits for that one's end, answers placed
// false and looks again. What was collected is dropped, placed false, where a writer has the log or
// where it is not longer than the file by then, and ErrPruned where housekeeping took the run. A
// failure leaves nothing new in the place.
//
// content hands put the whole of the log, once: it is on the disk when put returns, so content
// holds it no longer than that, and what content does behind put happens before the log takes its
// place, which it does not where content fails.
func (l *Logs) Place(ctx context.Context, run uuid.UUID, content func(put func(data []byte) error) error) (placed bool, err error) {
	key := keyOf(run, 1)
	current, others, err := l.placing(key)
	switch {
	case err != nil:
		return false, err
	case others != nil:
		select {
		case <-others:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	defer func() {
		l.mutex.Lock()
		defer l.mutex.Unlock()
		close(current.placing)
		current.placing = nil
		l.release(key, current)
	}()
	var beside string
	var size int64
	err = content(func(data []byte) (err error) {
		if len(data) == 0 {
			return nil
		}
		if beside, err = l.beside(run, data); err != nil {
			return fmt.Errorf("runlog: place the log of run %s: %w", run, err)
		}
		size = int64(len(data))
		return nil
	})
	if beside == "" {
		return false, err
	}
	if err == nil {
		placed, err = l.take(key, current, beside, size)
	}
	if !placed {
		if removed := os.Remove(beside); removed != nil && !errors.Is(removed, fs.ErrNotExist) {
			err = errors.Join(err, removed)
		}
		return false, err
	}
	if err := syncDirectory(l.Directory(run)); err != nil {
		return false, errors.Join(fmt.Errorf("runlog: place the log of run %s: %w", run, err), os.Remove(l.path(key)))
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	current.size = size
	current.wake()
	return true, nil
}

// placing takes the log's one place for a log to come, which the caller then closes, or answers
// others, which closes once the one who has it is done.
func (l *Logs) placing(key logKey) (current *entry, others <-chan struct{}, err error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.pruning[key.run] {
		return nil, nil, fmt.Errorf("runlog: the log of run %s: %w", key.run, ErrPruned)
	}
	current = l.entryOf(key)
	if current.placing != nil {
		return nil, current.placing, nil
	}
	current.placing = make(chan struct{}) // it keeps the entry, and with it a prune meanwhile
	return current, nil, nil
}

// beside writes data into a file of its own among the unplaced ones, synced and closed, and
// answers its path; the run's directory, which it is renamed into, stands then.
func (l *Logs) beside(run uuid.UUID, data []byte) (path string, err error) {
	for _, directory := range []string{l.Directory(run), l.unplaced} {
		if err := os.MkdirAll(directory, 0o750); err != nil {
			return "", err
		}
	}
	file, err := os.CreateTemp(l.unplaced, run.String()+"-*")
	if err != nil {
		return "", err
	}
	_, err = file.Write(data)
	if err == nil {
		err = file.Chmod(0o640) // CreateTemp's mode is 0600, a log's is this
	}
	if err == nil {
		err = l.sync(file)
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return "", errors.Join(err, os.Remove(file.Name()))
	}
	return filepath.Clean(file.Name()), nil
}

// take renames beside into the log's place, under the lock a prune and a writer's claim take.
func (l *Logs) take(key logKey, current *entry, beside string, size int64) (bool, error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.pruning[key.run] || current.pruned {
		return false, fmt.Errorf("runlog: the log of run %s: %w", key.run, ErrPruned)
	}
	found, err := l.sizeOf(key)
	if err != nil || current.writing || found >= size {
		return false, err
	}
	if err := os.Rename(beside, l.path(key)); err != nil {
		return false, fmt.Errorf("runlog: place the log of run %s: %w", key.run, err)
	}
	return true, nil
}

// Filled is content made size bytes long, which is longer than it is, as Journal.Fill makes a log:
// note at its end, as much of it as fits, zero bytes for the rest and a newline last.
func Filled(content []byte, note string, size int64) []byte {
	filled := make([]byte, size)
	at := copy(filled, content)
	copy(filled[at:size-1], note)
	filled[size-1] = '\n'
	return filled
}

// Room is how much a log of size bytes takes until its head is full (B71).
func (l *Logs) Room(size int64) int64 { return max(int64(l.head)-size, 0) }
