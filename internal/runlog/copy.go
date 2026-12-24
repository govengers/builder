package runlog

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
)

// ErrGap is a part of a copied log that begins after the copy's end: the bytes before it are
// asked for again (B89).
var ErrGap = errors.New("runlog: the copy lacks the bytes before this part")

// copySlack is what a copy may hold beyond the bound of a log (B71): the line that says how much
// was cut.
const copySlack = 4096

// Copier is the one writer of a run's log that copies the log another process writes, an agent's
// (B89): bytes land only at the copy's end, so its offsets are the original's, and the original
// applied B71's bound already. It is safe for concurrent use; Size and Close never wait for a
// write under way.
type Copier struct {
	logs *Logs
	log  logKey
	// mutex guards the file and closed; an append holds it across its write.
	mutex  sync.Mutex
	file   *os.File
	closed bool
	// written is the copy's size, closing that Close was asked for.
	written atomic.Int64
	closing atomic.Bool
}

// Copy claims one generation of a log as a copy: ErrWriting while another writer has it. The
// claim holds from now on, whatever the file does; the file opens at the first part, tried again
// at each one. A copy left by an earlier attempt goes on at its end.
func (l *Logs) Copy(run uuid.UUID, generation int64) (*Copier, error) {
	key := keyOf(run, generation)
	size, err := l.sizeOf(key)
	if err != nil {
		size = 0 // the first part opens the file and finds its end
	}
	if err := l.claim(key, size); err != nil {
		return nil, err
	}
	copier := &Copier{logs: l, log: key}
	copier.written.Store(size)
	return copier, nil
}

// Append takes the part of the original that begins at offset and answers the copy's size: what
// the copy has already is skipped, a part after its end is ErrGap, and nothing goes past the
// bound of a log (B71) plus its cut line. An append a Close came during closes the copy when it
// ends, and answers the close's error.
func (c *Copier) Append(offset int64, data []byte) (size int64, err error) {
	defer func() { // once the mutex is given back
		if c.closing.Load() {
			err = errors.Join(err, c.finish())
		}
	}()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	written := c.written.Load()
	if c.closed || c.closing.Load() {
		return written, ErrClosed
	}
	if c.file == nil {
		file, found, err := c.logs.create(c.log)
		if err != nil {
			return written, err
		}
		c.file, written = file, found
		c.written.Store(written)
		c.logs.grew(c.log, written)
	}
	switch {
	case offset > written:
		return written, ErrGap
	case offset+int64(len(data)) <= written:
		return written, nil
	}
	data = data[written-offset:]
	if room := c.logs.CopyBound() - written; int64(len(data)) > room {
		data = data[:max(room, 0)]
	}
	if len(data) == 0 {
		return written, nil
	}
	count, err := c.file.Write(data)
	written += int64(count)
	c.written.Store(written)
	c.logs.grew(c.log, written)
	if err != nil {
		return written, fmt.Errorf("runlog: copy the log of run %s: %w", c.log.run, err)
	}
	return written, nil
}

// CopyBound is the most a copy holds: the bound of a log (B71) and its cut line. With the default
// bounds it is protocol.MaximumLogBytes, the agent's own.
func (l *Logs) CopyBound() int64 { return int64(l.head + l.tail + copySlack) }

// Late says that nobody waits for what the copy still takes: followers and Look see the log as
// one no writer claims, while its bytes go on being written.
func (c *Copier) Late() { c.logs.late(c.log) }

// Awaited undoes Late: what is still to come is waited for again.
func (c *Copier) Awaited() { c.logs.awaited(c.log) }

// Size is the bytes the copy holds.
func (c *Copier) Size() int64 { return c.written.Load() }

// Close ends the copy and wakes the followers; closing twice is harmless. The log stays. While an
// append is under way it does both as it ends, so the claim holds until its bytes are counted.
func (c *Copier) Close() error {
	c.closing.Store(true)
	return c.finish()
}

// finish closes the copy unless an append holds it, which then does.
func (c *Copier) finish() error {
	if !c.mutex.TryLock() {
		return nil
	}
	defer c.mutex.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var err error
	if c.file != nil {
		err = c.file.Close()
	}
	c.logs.closed(c.log, c.written.Load())
	if err != nil {
		return fmt.Errorf("runlog: close the copy of run %s: %w", c.log.run, err)
	}
	return nil
}
