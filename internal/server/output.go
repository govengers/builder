package server

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	// outputMaximumBytes is how much a QueuedOutput holds while its writer does not take it.
	outputMaximumBytes = 8 << 20
	// outputFlushWait is how long Close waits for the queued lines to be written.
	outputFlushWait = time.Second
	// outputLineCharge is what a queued line costs beside its bytes: its copy's rounding and its
	// place in the queue.
	outputLineCharge = 64
)

// QueuedOutput is a writer that never blocks (B173), for the process's output of a server whose
// leadership must not wait for the disk under it: each Write is queued whole, one goroutine writes
// the queue in order, and a line that does not fit, or whose write fails, is dropped, counted and
// told once the output moves again.
type QueuedOutput struct {
	writer  io.Writer
	maximum int
	wait    time.Duration
	dropped prometheus.Counter
	// wake holds one signal that the queue or closed changed; written is closed once the goroutine
	// has written everything after Close.
	wake    chan struct{}
	written chan struct{}

	mutex sync.Mutex
	// queue are the lines not written yet; a nil one marks where lines are missing.
	queue  [][]byte
	held   int // what queue's lines and the one being written cost
	closed bool
	// missing are the lines dropped and not yet told of, since the first of them. due says that
	// they are told after the next write that succeeds: a write failed, no marker stands for them.
	missing int
	since   time.Time
	due     bool
}

// QueuedOutputOptions is what a QueuedOutput is made of.
type QueuedOutputOptions struct {
	Writer     io.Writer
	Registerer prometheus.Registerer
	// MaximumBytes bounds the memory of the queued lines; 0 is 8 MiB.
	MaximumBytes int
	// FlushWait bounds Close; 0 is a second.
	FlushWait time.Duration
}

// NewQueuedOutput starts the writing of a QueuedOutput; Close ends it.
func NewQueuedOutput(options *QueuedOutputOptions) (*QueuedOutput, error) {
	if options == nil || options.Writer == nil || options.Registerer == nil {
		return nil, errors.New("output: a writer and a registerer are required")
	}
	output := &QueuedOutput{
		writer: options.Writer, maximum: options.MaximumBytes, wait: options.FlushWait,
		dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: Namespace, Subsystem: "output", Name: "dropped_lines_total",
			Help: "Lines of the server's output dropped because standard error did not take them and the queue was full.",
		}),
		wake: make(chan struct{}, 1), written: make(chan struct{}),
	}
	if output.maximum == 0 {
		output.maximum = outputMaximumBytes
	}
	if output.wait == 0 {
		output.wait = outputFlushWait
	}
	if err := options.Registerer.Register(output.dropped); err != nil {
		return nil, fmt.Errorf("output: register metrics: %w", err)
	}
	go output.run()
	return output, nil
}

// Write queues a copy of line, which the caller may use again, and never fails or waits: a line the
// queue has no room for, or one after Close, is dropped and counted.
func (o *QueuedOutput) Write(line []byte) (int, error) {
	if len(line) == 0 {
		return 0, nil
	}
	o.mutex.Lock()
	defer o.mutex.Unlock()
	if o.closed || o.held+len(line)+outputLineCharge > o.maximum {
		if o.drop(line) {
			o.queue = append(o.queue, nil)
		}
	} else {
		o.queue = append(o.queue, bytes.Clone(line))
		o.held += len(line) + outputLineCharge
	}
	o.signal()
	return len(line), nil
}

// drop counts the lines of a write that did not go out, and says whether they begin a gap; the
// caller holds the mutex.
func (o *QueuedOutput) drop(text []byte) (begins bool) {
	lines := max(1, bytes.Count(text, []byte{'\n'}))
	o.dropped.Add(float64(lines))
	if begins = o.missing == 0; begins {
		o.since = time.Now()
	}
	o.missing += lines
	return begins
}

// signal wakes the goroutine; the caller holds the mutex.
func (o *QueuedOutput) signal() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// Close waits, at most a second, for the queued lines to be written. A write that hangs is left
// behind: the process ends with it.
func (o *QueuedOutput) Close() error {
	o.mutex.Lock()
	o.closed = true
	o.signal()
	o.mutex.Unlock()
	select {
	case <-o.written:
		return nil
	case <-time.After(o.wait):
		return fmt.Errorf("output: not written within %s", o.wait)
	}
}

// run writes the queue until it is empty after Close.
func (o *QueuedOutput) run() {
	defer close(o.written)
	midLine := false // a failed write left a part of a line, which the next must not continue
	write := func(line []byte) bool {
		if midLine {
			if _, err := o.writer.Write([]byte{'\n'}); err != nil {
				return false
			}
			midLine = false
		}
		written, err := o.writer.Write(line)
		if written > 0 {
			midLine = written < len(line)
		}
		return err == nil && written == len(line)
	}
	for {
		line, more := o.next()
		switch {
		case !more:
			o.tell(write) // a last try for what is still due
			return
		case line == nil:
			o.tell(write)
		default:
			sent := write(line)
			o.mutex.Lock()
			o.held -= len(line) + outputLineCharge
			if !sent { // there is nowhere to report it but the gap
				o.drop(line)
				o.due = true
			}
			due := sent && o.due
			o.mutex.Unlock()
			if due {
				o.tell(write)
			}
		}
	}
}

// next takes the head of the queue, waiting for one; false once Close found the queue empty.
func (o *QueuedOutput) next() ([]byte, bool) {
	for {
		o.mutex.Lock()
		if len(o.queue) > 0 {
			line := o.queue[0]
			o.queue[0] = nil
			o.queue = o.queue[1:]
			o.mutex.Unlock()
			return line, true
		}
		closed := o.closed
		o.mutex.Unlock()
		if closed {
			return nil, false
		}
		<-o.wake
	}
}

// tell writes the one event of a gap, how many lines are missing and since when, past the queue, so
// that it cannot be dropped for its room. It stays due while its write fails.
func (o *QueuedOutput) tell(write func([]byte) bool) {
	o.mutex.Lock()
	missing, since := o.missing, o.since
	o.missing, o.due = 0, false
	o.mutex.Unlock()
	if missing == 0 {
		return // told already
	}
	var line bytes.Buffer
	we := wideevent.Begin(wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &line}), "output.dropped")
	we.Int("output.dropped_lines", missing).String("output.dropped_since", since.UTC().Format(time.RFC3339Nano))
	we.Failure(errors.New("standard error did not take the output and lines were dropped"))
	we.Emit()
	if write(line.Bytes()) {
		return
	}
	o.mutex.Lock()
	o.missing, o.since, o.due = missing+o.missing, since, true
	o.mutex.Unlock()
}
