package runlog

import (
	"errors"
	"fmt"
	"os"
	"sync"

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
// applied B71's bound already. It is safe for concurrent use.
type Copier struct {
	logs    *Logs
	run     uuid.UUID
	mutex   sync.Mutex
	file    *os.File
	written int64
	closed  bool
}

// Copy opens the run's log as a copy: ErrWriting while another writer has it open. A copy left
// by an earlier attempt goes on at its end.
func (l *Logs) Copy(run uuid.UUID) (*Copier, error) {
	file, size, err := l.open(run)
	if err != nil {
		return nil, err
	}
	return &Copier{logs: l, run: run, file: file, written: size}, nil
}

// Append takes the part of the original that begins at offset and answers the copy's size: what
// the copy has already is skipped, a part after its end is ErrGap, and nothing goes past the
// bound of a log (B71) plus its cut line.
func (c *Copier) Append(offset int64, data []byte) (int64, error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	switch {
	case c.closed:
		return c.written, ErrClosed
	case offset > c.written:
		return c.written, ErrGap
	case offset+int64(len(data)) <= c.written:
		return c.written, nil
	}
	data = data[c.written-offset:]
	if room := c.logs.CopyBound() - c.written; int64(len(data)) > room {
		data = data[:max(room, 0)]
	}
	if len(data) == 0 {
		return c.written, nil
	}
	written, err := c.file.Write(data)
	c.written += int64(written)
	c.logs.grew(c.run, c.written)
	if err != nil {
		return c.written, fmt.Errorf("runlog: copy the log of run %s: %w", c.run, err)
	}
	return c.written, nil
}

// CopyBound is the most a copy holds: the bound of a log (B71) and its cut line. With the default
// bounds it is protocol.MaximumLogBytes, the agent's own.
func (l *Logs) CopyBound() int64 { return int64(l.head + l.tail + copySlack) }

// Size is the bytes the copy holds.
func (c *Copier) Size() int64 {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.written
}

// Close ends the copy and wakes the followers; closing twice is harmless. The log stays.
func (c *Copier) Close() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	err := c.file.Close()
	c.logs.closed(c.run, c.written)
	if err != nil {
		return fmt.Errorf("runlog: close the copy of run %s: %w", c.run, err)
	}
	return nil
}
