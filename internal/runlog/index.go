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
// (B128's stated limit). Before the first entry's bytes the index notes, durably, that entries
// began: bytes it did not count before that mark are the build's, after it an entry's, and a build
// part after it is refused (ErrEntriesBegun). Finalize notes where the window begins before it
// appends it, so one cut off in between completes it, never writes it twice; nothing is appended
// once it began.
//
// Every append syncs the log and the state (and log.tail past the head): an fsync takes tens of
// milliseconds on some disks, under the index's mutex, so a caller appends from a worker of its
// own, never on a path that plans or dispatches work (B5). It is safe for concurrent use.
type Index struct {
	logs    *Logs
	run     uuid.UUID
	mutex   sync.Mutex
	file    *os.File
	written int64
	state   indexState
	closed  bool
	// compactDue says log.tail grew past twice the window: commit compacts it once its state is out.
	compactDue bool
	// crash, nil outside tests, is asked at the points a crash matters ("build": a build part
	// written, its state not; "entry": an entry written, its state not; "window": Finalize's beginning noted, nothing appended; "written": the
	// window appended, not noted finalized): an error is a crash there.
	crash func(point string) error
}

// ErrEntriesBegun is a part of the build's log after the first unit's entry: the build's log comes
// before every entry (B128).
var ErrEntriesBegun = errors.New("runlog: the index's entries began; the build's log comes before them")

// indexState is what index.json holds.
type indexState struct {
	Build  int64  `json:"build"`  // the bytes of the build's log the index holds
	Cursor string `json:"cursor"` // the caller's cursor of the last entry written
	Over   int64  `json:"over"`   // the bytes that went past the head, into log.tail
	// Log and Tail are the log's and log.tail's lengths the state counted: bytes past them were
	// written and not counted (a crash before the state), and a reopened index counts them.
	Log  int64 `json:"log"`
	Tail int64 `json:"tail"`
	// EntriesBegun is noted, durably, before the first entry's bytes: from then on uncounted bytes
	// are an entry's, never the build's, and a build part is refused.
	EntriesBegun bool `json:"entriesBegun"`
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
	if err := index.reconcile(); err != nil {
		return nil, errors.Join(err, index.release())
	}
	return index, nil
}

// reconcile counts what was written after the last state (a crash between bytes and their state):
// before the first entry those bytes are the build's, so a part sent again skips them rather than
// repeating them; after it, an entry repeats (the stated limit). The window and a finalized index's
// leftover log.tail need no count: Finalize knows where its window began.
func (x *Index) reconcile() error {
	if x.state.Finalized {
		if err := os.Remove(x.path(indexTailName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return x.fail("remove the window of", err)
		}
		return nil
	}
	tail, err := x.tailLength()
	if err != nil {
		return err
	}
	if x.state.WindowAt != nil || (x.written == x.state.Log && tail == x.state.Tail) {
		return nil
	}
	uncounted := max(x.written-x.state.Log, 0)
	if past := tail - x.state.Tail; past > 0 { // a compaction only ever shortens log.tail, counted already
		uncounted += past
		x.state.Over += past
	}
	if !x.state.EntriesBegun {
		x.state.Build += uncounted
	}
	return x.save(false)
}

// tailLength is log.tail's length, 0 without one.
func (x *Index) tailLength() (int64, error) {
	information, err := os.Stat(x.path(indexTailName))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, x.fail("read the window of", err)
	}
	return information.Size(), nil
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
	case x.state.WindowAt != nil:
		return ErrClosed
	case x.state.EntriesBegun:
		return ErrEntriesBegun
	case offset > x.state.Build:
		return ErrGap
	case offset+int64(len(data)) <= x.state.Build:
		return nil
	}
	data = data[x.state.Build-offset:]
	if err := x.write(data); err != nil {
		return err
	}
	if err := x.crashAt("build"); err != nil {
		return err
	}
	x.state.Build += int64(len(data))
	return x.commit()
}

// AppendEntry appends one unit's entry, then notes cursor as the last entry written.
func (x *Index) AppendEntry(data []byte, cursor string) error {
	x.mutex.Lock()
	defer x.mutex.Unlock()
	if x.closed || x.state.Finalized || x.state.WindowAt != nil {
		return ErrClosed // nothing after Finalize began: an entry would land inside its window
	}
	if !x.state.EntriesBegun {
		x.state.EntriesBegun = true
		if err := x.save(true); err != nil {
			return err
		}
	}
	if err := x.write(data); err != nil {
		return err
	}
	if err := x.crashAt("entry"); err != nil {
		return err
	}
	x.state.Cursor = cursor
	return x.commit()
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
		if err := x.save(true); err != nil {
			return err
		}
	}
	if err := x.crashAt("window"); err != nil {
		return err
	}
	if written := x.written - *x.state.WindowAt; written < int64(len(window)) {
		if err := x.appendLog(window[written:]); err != nil {
			return err
		}
	}
	if err := x.crashAt("written"); err != nil {
		return err
	}
	x.state.Finalized = true
	if err := x.save(true); err != nil {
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
	x.compactDue = information.Size() > 2*int64(x.logs.tail)
	return nil
}

// compact keeps only the last mebibyte of log.tail, written aside and renamed over it.
func (x *Index) compact() error {
	window, err := x.window()
	if err != nil {
		return err
	}
	if err := x.replace(indexTailName, window, true); err != nil {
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

// commit saves the state of what was just written, then compacts log.tail if it grew too long and
// saves again: a crash between the two finds log.tail shorter than counted, which counts nothing.
func (x *Index) commit() error {
	if err := x.save(false); err != nil {
		return err
	}
	if !x.compactDue {
		return nil
	}
	x.compactDue = false
	if err := x.compact(); err != nil {
		return err
	}
	return x.save(false)
}

// crashAt is a test's crash at Finalize's point, nil outside tests.
func (x *Index) crashAt(point string) error {
	if x.crash == nil {
		return nil
	}
	return x.crash(point)
}

// save writes the state, after the log's bytes it counts are synced, with the lengths it counted.
// A durable save also syncs the directory, so its rename survives a machine's crash: the marks
// (entries begun, the window's beginning, finalized) need it. A routine save does not: lost, it
// leaves the state before it, which counts fewer bytes, and a reopened index counts the rest
// (reconcile), so only an entry can repeat.
func (x *Index) save(durable bool) error {
	tail, err := x.tailLength()
	if err != nil {
		return err
	}
	x.state.Log, x.state.Tail = x.written, tail
	raw, err := json.Marshal(x.state)
	if err == nil {
		err = x.logs.sync(x.file)
	}
	if err == nil {
		err = x.replace(indexStateName, raw, durable)
	}
	if err != nil {
		return x.fail("write the state of", err)
	}
	return nil
}

// replace writes data into a synced file beside the log and renames it over name, and, durable,
// syncs the directory: name holds the old or the new data whatever crashes, and durable the new one
// once it returned.
func (x *Index) replace(name string, data []byte, durable bool) error {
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
	if !durable {
		return nil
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
