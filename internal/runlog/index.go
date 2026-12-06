package runlog

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/google/uuid"
)

// The files an index keeps beside its log (B128): its state and the window past the head.
const (
	indexStateName = "index.json"
	indexTailName  = "log.tail"
)

// Index is the one writer of a units run's log (B128), which the leader writes over the run's life
// and across its own restarts: first the build's log, copied as its parts arrive, then one entry per
// decided unit. The log stays bound as one log (B71): its first fifteen mebibytes at once, the rest
// kept on disk in log.tail, a window of the last mebibyte, until Finalize writes the line that says
// how much was cut and that window. index.json beside it holds how much of the build's log the
// index has, the cursor of the last entry, and how much went past the head, so an Index opened again
// after a restart goes on where its state says.
//
// The state is written after the bytes it counts, and those are synced first, the log's and the
// window's, the state itself by a synced file renamed into place: a crash between the two, of the
// process or of the machine, writes the same part or entry again when the leader goes on, a
// duplicate, never a loss. Each entry names its unit and attempt, so a reader tells a repeated one
// (B128's stated limit). Finalize notes where the window begins before it appends it, so one cut off
// in between completes it, never writes it twice. It is safe for concurrent use.
type Index struct {
	logs    *Logs
	run     uuid.UUID
	mutex   sync.Mutex
	file    *os.File
	written int64
	state   indexState
	closed  bool
	// windowWritten, nil outside tests, is called once Finalize appended the window, before it
	// notes the index finalized: an error there is a crash at that point.
	windowWritten func() error
}

// indexState is what index.json holds.
type indexState struct {
	Build  int64  `json:"build"`  // the bytes of the build's log the index holds
	Cursor string `json:"cursor"` // the caller's cursor of the last entry written
	Over   int64  `json:"over"`   // the bytes that went past the head, into log.tail
	// WindowAt is the log's length where Finalize began to append the cut line and the window.
	WindowAt  *int64 `json:"windowAt,omitempty"`
	Finalized bool   `json:"finalized"` // the cut line and the window are in the log
}

// Index opens the run's log as its index: ErrWriting while another writer has it open. An index
// left by an earlier process goes on where its state says.
func (l *Logs) Index(run uuid.UUID) (*Index, error) {
	file, size, err := l.open(run)
	if err != nil {
		return nil, err
	}
	index := &Index{logs: l, run: run, file: file, written: size}
	raw, err := os.ReadFile(index.path(indexStateName))
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return nil, errors.Join(index.fail("read the state of", err), index.release())
	default:
		if err := json.Unmarshal(raw, &index.state); err != nil {
			return nil, errors.Join(index.fail("read the state of", err), index.release())
		}
	}
	return index, nil
}

// BuildBytes is how much of the build's log the index holds.
func (x *Index) BuildBytes() int64 {
	x.mutex.Lock()
	defer x.mutex.Unlock()
	return x.state.Build
}

// Cursor is the cursor of the last entry written, empty before the first.
func (x *Index) Cursor() string {
	x.mutex.Lock()
	defer x.mutex.Unlock()
	return x.state.Cursor
}

// AppendBuild takes the part of the build's log that begins at offset, as a Copier takes an agent's
// log: what the index has already is skipped, a part after its end is ErrGap.
func (x *Index) AppendBuild(offset int64, data []byte) error {
	x.mutex.Lock()
	defer x.mutex.Unlock()
	switch {
	case x.closed || x.state.Finalized:
		return ErrClosed
	case offset > x.state.Build:
		return ErrGap
	case offset+int64(len(data)) <= x.state.Build:
		return nil
	}
	data = data[x.state.Build-offset:]
	if err := x.write(data); err != nil {
		return err
	}
	x.state.Build += int64(len(data))
	return x.save()
}

// AppendEntry appends one unit's entry, then notes cursor as the last entry written.
func (x *Index) AppendEntry(data []byte, cursor string) error {
	x.mutex.Lock()
	defer x.mutex.Unlock()
	if x.closed || x.state.Finalized {
		return ErrClosed
	}
	if err := x.write(data); err != nil {
		return err
	}
	x.state.Cursor = cursor
	return x.save()
}

// Finalize writes, at the run's end, the line that says how much was cut and the window of the last
// mebibyte (B71), then closes the index; once done, it does nothing again.
func (x *Index) Finalize() error {
	x.mutex.Lock()
	defer x.mutex.Unlock()
	if x.closed {
		return ErrClosed
	}
	if !x.state.Finalized {
		if err := x.writeWindow(); err != nil {
			return err
		}
	}
	return x.release()
}

// writeWindow writes the cut line and the window into the log, notes the index finalized and
// removes log.tail; the caller holds the mutex. Where the window begins is noted first: a Finalize
// cut off after part of the window went in appends only the rest.
func (x *Index) writeWindow() error {
	window, err := x.window()
	if err != nil {
		return err
	}
	if dropped := x.state.Over - int64(len(window)); dropped > 0 {
		window = append(fmt.Appendf(nil, "\n[builder] %d bytes of the log were cut here; it keeps the first and the last bytes (design B71)\n", dropped), window...)
	}
	if x.state.WindowAt == nil {
		x.state.WindowAt = new(x.written)
		if err := x.save(); err != nil {
			return err
		}
	}
	if written := x.written - *x.state.WindowAt; written < int64(len(window)) {
		if err := x.appendLog(window[written:]); err != nil {
			return err
		}
	}
	if x.windowWritten != nil {
		if err := x.windowWritten(); err != nil {
			return err
		}
	}
	x.state.Finalized = true
	if err := x.save(); err != nil {
		return err
	}
	if err := os.Remove(x.path(indexTailName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return x.fail("remove the window of", err)
	}
	return nil
}

// Close ends this writer without finalizing (the leader's stop): the next Index goes on.
func (x *Index) Close() error {
	x.mutex.Lock()
	defer x.mutex.Unlock()
	if x.closed {
		return nil
	}
	return x.release()
}

// write appends data within the head, the rest to log.tail; the caller holds the mutex.
func (x *Index) write(data []byte) error {
	if room := int64(x.logs.head) - x.written; room > 0 {
		part := data[:min(room, int64(len(data)))]
		if err := x.appendLog(part); err != nil {
			return err
		}
		data = data[len(part):]
	}
	if len(data) == 0 {
		return nil
	}
	tail, err := os.OpenFile(x.path(indexTailName), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o640) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return x.fail("open the window of", err)
	}
	_, err = tail.Write(data)
	if err == nil {
		err = x.logs.sync(tail) // before the state counts it
	}
	information, statErr := tail.Stat()
	if err = errors.Join(err, statErr, tail.Close()); err != nil {
		return x.fail("write the window of", err)
	}
	x.state.Over += int64(len(data))
	if information.Size() > 2*int64(x.logs.tail) {
		return x.compact()
	}
	return nil
}

// compact keeps only the last mebibyte of log.tail, written aside and renamed over it.
func (x *Index) compact() error {
	window, err := x.window()
	if err != nil {
		return err
	}
	if err := x.replace(indexTailName, window); err != nil {
		return x.fail("compact the window of", err)
	}
	return nil
}

// window is the last mebibyte of log.tail, empty without one.
func (x *Index) window() ([]byte, error) {
	data, err := os.ReadFile(x.path(indexTailName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, x.fail("read the window of", err)
	}
	return data[max(len(data)-x.logs.tail, 0):], nil
}

// appendLog appends data to the log file and wakes its followers.
func (x *Index) appendLog(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	written, err := x.file.Write(data)
	x.written += int64(written)
	x.logs.grew(x.run, x.written)
	if err != nil {
		return x.fail("write", err)
	}
	return nil
}

// save writes the state, after the log's bytes it counts are synced.
func (x *Index) save() error {
	raw, err := json.Marshal(x.state)
	if err == nil {
		err = x.logs.sync(x.file)
	}
	if err == nil {
		err = x.replace(indexStateName, raw)
	}
	if err != nil {
		return x.fail("write the state of", err)
	}
	return nil
}

// replace writes data into a synced file beside the log and renames it over name, then syncs the
// directory: name holds the old or the new data whatever crashes.
func (x *Index) replace(name string, data []byte) error {
	aside := x.path(name + ".new")
	file, err := os.OpenFile(aside, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640) //nolint:gosec // G304: the path is builder's own
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err == nil {
		err = x.logs.sync(file)
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return err
	}
	if err := os.Rename(aside, x.path(name)); err != nil {
		return err
	}
	directory, err := os.Open(x.logs.Directory(x.run))
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

// release closes the file and ends this writer, waking the followers.
func (x *Index) release() error {
	x.closed = true
	err := x.file.Close()
	x.logs.closed(x.run, x.written)
	if err != nil {
		return x.fail("close", err)
	}
	return nil
}

func (x *Index) path(name string) string { return filepath.Join(x.logs.Directory(x.run), name) }

func (x *Index) fail(what string, err error) error {
	return fmt.Errorf("runlog: %s the index of run %s: %w", what, x.run, err)
}
