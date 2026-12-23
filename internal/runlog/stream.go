package runlog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
)

// ErrClosed is a write to a log whose writer was closed.
var ErrClosed = errors.New("runlog: the log is closed")

// ErrWriting is a second writer of one run's log: a log has one writer at a time (B72).
var ErrWriting = errors.New("runlog: the log has a writer")

// Writer appends to one run's log: the first fifteen mebibytes at once, the rest through the
// window of the last mebibyte when the writer closes (package comment). It is safe for concurrent use.
type Writer struct {
	logs    *Logs
	run     uuid.UUID
	mutex   sync.Mutex
	file    *os.File
	written atomic.Int64 // bytes in the file, read without the mutex the I/O holds
	head    int
	tail    *window
	closed  bool
}

// Write appends data; it never blocks on a follower.
func (w *Writer) Write(data []byte) (int, error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if w.closed {
		return 0, ErrClosed
	}
	accepted := len(data)
	if room := int64(w.head) - w.written.Load(); room > 0 {
		part := data[:min(room, int64(len(data)))]
		if err := w.append(part); err != nil {
			return 0, err
		}
		data = data[len(part):]
	}
	w.tail.write(data)
	return accepted, nil
}

// Size is the bytes the log file holds: after Close, the whole log (B8). It never waits for a
// write in progress, so a stalled disk does not stall its reader (an agent's hello, B86).
func (w *Writer) Size() int64 {
	return w.written.Load()
}

// Close writes what the window holds, after the line that says how much was cut, and wakes the
// followers; closing twice is harmless. The log stays.
func (w *Writer) Close() error {
	return w.close(false)
}

// CloseDurably is Close with the file's contents synced before it closes: the log an agent's
// `finished` names the length of survives a crash (B89). The caller syncs the directory.
func (w *Writer) CloseDurably() error {
	return w.close(true)
}

func (w *Writer) close(durably bool) error {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	var err error
	if w.tail.dropped > 0 {
		err = w.append(fmt.Appendf(nil, "\n[builder] %d bytes of the log were cut here; it keeps the first and the last bytes (design B71)\n", w.tail.dropped))
	}
	if err == nil {
		err = w.append(w.tail.bytes())
	}
	if err == nil && durably {
		err = w.logs.sync(w.file)
	}
	err = errors.Join(err, w.file.Close())
	w.logs.closed(w.run, w.written.Load())
	if err != nil {
		return fmt.Errorf("runlog: close the log of run %s: %w", w.run, err)
	}
	return nil
}

func (w *Writer) append(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	written, err := w.file.Write(data)
	w.logs.grew(w.run, w.written.Add(int64(written)))
	if err != nil {
		return fmt.Errorf("runlog: write the log of run %s: %w", w.run, err)
	}
	return nil
}

// window keeps the last capacity bytes written to it and counts the bytes it dropped: a ring
// that grows until it is full.
type window struct {
	capacity int
	data     []byte
	start    int
	dropped  int64
}

func newWindow(capacity int) *window { return &window{capacity: capacity} }

func (w *window) write(data []byte) {
	for len(data) > 0 {
		if len(w.data) < w.capacity {
			taken := min(w.capacity-len(w.data), len(data))
			w.data = append(w.data, data[:taken]...)
			data = data[taken:]
			continue
		}
		taken := min(w.capacity-w.start, len(data))
		copy(w.data[w.start:], data[:taken])
		w.dropped += int64(taken)
		w.start = (w.start + taken) % w.capacity
		data = data[taken:]
	}
}

func (w *window) bytes() []byte {
	return append(w.data[w.start:len(w.data):len(w.data)], w.data[:w.start]...)
}

// Follower reads one run's log by offset and waits for it to grow or end.
type Follower struct {
	logs *Logs
	run  uuid.UUID
	file *os.File
	once sync.Once
}

// Wait blocks until the log holds more than offset bytes, or it is complete: the run ended and
// no writer is open. It answers the log's size then, or ErrPruned once housekeeping took the log.
func (f *Follower) Wait(ctx context.Context, offset int64) (size int64, complete bool, err error) {
	for {
		f.logs.mutex.Lock()
		current := f.logs.entries[f.run]
		size, complete = current.size, current.ended && !current.writing
		changed, pruned := current.changed, current.pruned || f.logs.pruning[f.run]
		f.logs.mutex.Unlock()
		if pruned {
			return size, false, ErrPruned
		}
		if size > offset || complete {
			return size, complete, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return size, false, ctx.Err()
		}
	}
}

// State is what Wait answers, without waiting: the log's size and whether it is complete.
func (f *Follower) State() (size int64, complete bool, err error) {
	f.logs.mutex.Lock()
	defer f.logs.mutex.Unlock()
	current := f.logs.entries[f.run]
	if current.pruned || f.logs.pruning[f.run] {
		return current.size, false, ErrPruned
	}
	return current.size, current.ended && !current.writing, nil
}

// AdmitEnd says whether the follower may send the log's end: not once housekeeping took the log
// (B75). It is decided under the lock Prune takes, so a prune comes either before it, and the
// end is refused, or after it.
func (f *Follower) AdmitEnd() bool {
	f.logs.mutex.Lock()
	defer f.logs.mutex.Unlock()
	return !f.logs.entries[f.run].pruned && !f.logs.pruning[f.run]
}

// Pruned says whether housekeeping took the log (B75).
func (f *Follower) Pruned() bool {
	f.logs.mutex.Lock()
	defer f.logs.mutex.Unlock()
	return f.logs.entries[f.run].pruned || f.logs.pruning[f.run]
}

// ReadAt reads the log's bytes at offset (io.ReaderAt).
func (f *Follower) ReadAt(data []byte, offset int64) (int, error) {
	if err := f.open(); err != nil {
		return 0, err
	}
	read, err := f.file.ReadAt(data, offset)
	if errors.Is(err, io.EOF) && read > 0 {
		return read, nil
	}
	return read, err
}

// Stat describes the file the follower reads, opened at its first read: the one whose bytes it
// answers, even if another file took the log's path since.
func (f *Follower) Stat() (os.FileInfo, error) {
	if err := f.open(); err != nil {
		return nil, err
	}
	return f.file.Stat()
}

func (f *Follower) open() error {
	if f.file != nil {
		return nil
	}
	file, err := os.Open(f.logs.Path(f.run))
	if err != nil {
		return fmt.Errorf("runlog: open the log of run %s: %w", f.run, err)
	}
	f.file = file
	return nil
}

// Close stops following; closing twice is harmless.
func (f *Follower) Close() error {
	var err error
	f.once.Do(func() {
		f.logs.mutex.Lock()
		current := f.logs.entries[f.run]
		current.followers--
		f.logs.release(f.run, current)
		f.logs.mutex.Unlock()
		if f.file != nil {
			err = f.file.Close()
		}
	})
	return err
}
