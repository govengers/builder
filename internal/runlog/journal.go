package runlog

import (
	"errors"
	"fmt"
	"os"

	"github.com/google/uuid"
)

// Journal is the writer of a units run's own log (B128): the record holds how much of it counts,
// so it is cut to that and appended to, each part synced before the record is told. Nothing here
// wakes a reader: Logs.Wake does, once the record counts the part.
type Journal struct {
	logs *Logs
	log  logKey
	file *os.File
	size int64
}

// Journal opens the run's log for its one writer, ErrWriting while another has it and ErrPruned
// while a prune of it is announced.
func (l *Logs) Journal(run uuid.UUID) (*Journal, error) {
	l.mutex.Lock()
	pruning := l.pruning[run]
	l.mutex.Unlock()
	if pruning {
		return nil, fmt.Errorf("runlog: the log of run %s: %w", run, ErrPruned)
	}
	key := keyOf(run, 1)
	file, size, err := l.open(key)
	if err != nil {
		return nil, err
	}
	return &Journal{logs: l, log: key, file: file, size: size}, nil
}

// Size is the file's length when it was opened, and after what was done since.
func (j *Journal) Size() int64 { return j.size }

// Room is how much the log takes until its head is full (B71).
func (j *Journal) Room() int64 { return max(int64(j.logs.head)-j.size, 0) }

// Truncate cuts the log to size bytes: what lies past what the record counts was never shown.
func (j *Journal) Truncate(size int64) error {
	if size >= j.size {
		return nil
	}
	if err := j.file.Truncate(size); err != nil {
		return j.fail("cut back", err)
	}
	j.size = size
	return nil
}

// Fill makes the log size bytes long again, which is longer than it is, after it lost some: note
// at its end, as much of it as fits, zero bytes for the rest and a newline last, so what the record
// counts keeps its place and what follows begins a line (B128). A fill that failed leaves the log
// as short as it found it: the next one writes it anew, rather than trust bytes no sync vouched
// for.
func (j *Journal) Fill(note string, size int64) error {
	found := j.size
	if err := j.fill(note, size); err != nil {
		return errors.Join(err, j.Truncate(found))
	}
	return nil
}

func (j *Journal) fill(note string, size int64) error {
	if err := j.Append([]byte(note[:min(int64(len(note)), size-j.size-1)])); err != nil {
		return err
	}
	if err := j.file.Truncate(size - 1); err != nil {
		return j.fail("fill", err)
	}
	j.size = size - 1
	return j.Append([]byte("\n"))
}

// Sync puts the log and its name on disk. An end of the log asks for it first: where Fill could
// not cut back, the file has its full length and nothing says that it is on disk.
func (j *Journal) Sync() error {
	err := j.logs.sync(j.file)
	if err == nil {
		err = syncDirectory(j.logs.Directory(j.log.run))
	}
	if err != nil {
		return j.fail("sync", err)
	}
	return nil
}

// Append writes data at the log's end and syncs it, and with the first bytes the directory that
// names the file.
func (j *Journal) Append(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	first := j.size == 0
	written, err := j.logs.write(j.file, data)
	j.size += int64(written)
	if err == nil {
		err = j.logs.sync(j.file)
	}
	if err == nil && first {
		err = syncDirectory(j.logs.Directory(j.log.run))
	}
	if err != nil {
		return j.fail("write", err)
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

// Close ends this writer.
func (j *Journal) Close() error {
	err := j.file.Close()
	j.logs.closed(j.log, j.size)
	if err != nil {
		return j.fail("close", err)
	}
	return nil
}

func (j *Journal) fail(what string, err error) error {
	return fmt.Errorf("runlog: %s the log of run %s: %w", what, j.log.run, err)
}
