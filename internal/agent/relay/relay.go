// Package relay copies the agent's run logs to the leader (design B89): the agent's file is the
// original, each pair the machine hands it is followed from the leader's offset and sent as binary
// frames on the connection that delivers, `resend` restarts a run's copy at an offset, a welcome
// names where the leader's copies end, `logEnd` goes once the file is complete, and the log is
// removed once the leader wants no more of it. Nothing is queued but what a follower reads: a slow
// server stalls the copy, never the runner.
package relay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/runlog"
)

// The bounds of a copy (B89).
const (
	// chunkBytes is the most one binary frame carries.
	chunkBytes = 64 << 10
	// settledBound is how long a settled pair's copy may still run to its logEnd: the leader takes
	// frames of a terminal run that long (B89's 60 s), then the log goes either way.
	settledBound = 60 * time.Second
)

// Sender is the agent's socket as the relay uses it.
type Sender interface {
	Send(generation int64, frame any) error
	SendBinary(generation int64, data []byte) error
}

// Options are a Relay's dependencies; Logs and Sender are required. Logs is the executor's, rooted
// at the agent's directory, so a follower wakes on the writer's growth; Registerer and Namespace,
// optional together, take its metric.
type Options struct {
	Logs       *runlog.Logs
	Sender     Sender
	Registerer prometheus.Registerer
	Namespace  string
	// settledBound is settledBound's value; the tests shorten it.
	settledBound time.Duration
}

// Relay copies the logs of the pairs the machine hands it.
type Relay struct {
	options Options
	sent    prometheus.Counter
	closing chan struct{} // closed by Close: every copy ends
	close   sync.Once
	wait    sync.WaitGroup

	mutex      sync.Mutex
	welcomed   int64               // the generation of the last welcome, delivering or about to
	delivering int64               // the generation that delivers, 0 while none does
	offsets    map[uuid.UUID]int64 // by run: where the leader's copy ends, as the last welcome named it
	copies     map[runs.Pair]*copier
	changed    chan struct{} // closed and replaced at every change a copy waits for
	progressed chan struct{} // closed and replaced whenever a copy's backlog changed: Flush waits on it
}

// New checks the options; the relay copies until Close.
func New(options Options) (*Relay, error) {
	if options.Logs == nil || options.Sender == nil {
		return nil, errors.New("relay: Logs and Sender are required")
	}
	if options.settledBound == 0 {
		options.settledBound = settledBound
	}
	sent := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: options.Namespace, Subsystem: "agent", Name: "log_bytes_total",
		Help: "Bytes of the runs' logs the agent sent to the leader (design B89), resends included.",
	})
	if options.Registerer != nil {
		if err := options.Registerer.Register(sent); err != nil {
			return nil, fmt.Errorf("relay: %w", err)
		}
	}
	return &Relay{
		options: options, sent: sent, closing: make(chan struct{}),
		offsets: map[uuid.UUID]int64{}, copies: map[runs.Pair]*copier{}, changed: make(chan struct{}), progressed: make(chan struct{}),
	}, nil
}

// Follow makes the pair's log the relay's to copy until Settled (the machine's Follow). restored
// says the agent restored the pair with its kept outcome after a restart: its log is final on disk
// and no writer touches it again, so the relay marks it complete itself; a pair handed to the
// executor now is complete once the executor ended it. The log need not exist yet.
func (r *Relay) Follow(pair runs.Pair, restored bool) {
	follower, err := r.options.Logs.Follow(pair.Run)
	if err != nil {
		return // housekeeping took it: nothing to copy
	}
	if restored {
		r.options.Logs.End(pair.Run)
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.copies[pair] != nil || r.closed() {
		_ = follower.Close()
		return
	}
	copying := &copier{relay: r, pair: pair, follower: follower, sentGeneration: -1}
	r.copies[pair] = copying
	r.wait.Add(1)
	go copying.run()
}

// Settled says the leader wants no more of the pair's log, and why (the machine's Settled). After
// the leader's `settled` (runs.EndSettled) a cancelled run's tail and logEnd are still owed: the
// copy runs on to its logEnd, within settledBound, then its log is removed. After a retire or an
// abandonment the leader takes nothing more: the copy stops and the log is removed before Settled
// returns, since the run's next fence writes the same path (B89). An unknown pair is ignored.
func (r *Relay) Settled(pair runs.Pair, why runs.Ending) {
	final := why != runs.EndSettled
	r.mutex.Lock()
	copying := r.copies[pair]
	if copying == nil {
		r.mutex.Unlock()
		return
	}
	if !final {
		if copying.settledAt.IsZero() {
			copying.settledAt = time.Now()
			r.changeLocked()
		}
		r.mutex.Unlock()
		return
	}
	delete(r.copies, pair)
	copying.stopped = true
	r.changeLocked()
	close(r.progressed) // Flush no longer waits for it
	r.progressed = make(chan struct{})
	r.mutex.Unlock()
	// Short, since the run's next pair waits for it: the copy is told to stop, never awaited (a send
	// it is in may take the socket's write bound); it no longer touches the log's path, and bytes it
	// still sends are an older fence's, which the leader drops (B89).
	_ = execute.RemoveLog(r.options.Logs.Directory(pair.Run))
}

// Welcomed reads where the leader's copies end (`welcome.assignments[].logBytes`); nothing is sent
// before the connection delivers.
func (r *Relay) Welcomed(welcome protocol.Welcome) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.welcomed, r.delivering = welcome.Generation, 0
	r.offsets = map[uuid.UUID]int64{}
	for _, assignment := range welcome.Assignments {
		r.offsets[assignment.Run] = assignment.LogBytes
	}
	r.changeLocked()
}

// Deliver says the welcomed connection delivers: every copy sends from where the leader's ends.
func (r *Relay) Deliver() {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.delivering = r.welcomed
	r.changeLocked()
}

// Resend restarts a run's copy at the offset the leader names (`resend`, a gap in its copy).
func (r *Relay) Resend(data []byte) error {
	var resend protocol.Resend
	if err := protocol.Decode(data, &resend); err != nil {
		return err
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	for pair, copying := range r.copies {
		if pair.Run == resend.Run {
			copying.resend = &resend.Offset
		}
	}
	r.changeLocked()
	return nil
}

// Close ends every copy and waits for them; a log not removed yet stays for the next process.
func (r *Relay) Close() {
	r.close.Do(func() { close(r.closing) })
	r.wait.Wait()
}

func (r *Relay) closed() bool {
	select {
	case <-r.closing:
		return true
	default:
		return false
	}
}

// context is a context that ends when the relay closes.
func (r *Relay) context() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-r.closing:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// Flush waits until every copy has sent what its log holds, and its logEnd once complete, on the
// connection that delivers, or ctx ends: the agent's stop calls it within B86's bound while its
// socket still delivers, so a run's last bytes go out with its last frames. A log not flushed
// stays and the next start sends it from where the leader's copy ends (a kept outcome's pair is
// followed again at restore). Without a delivering connection there is nothing to wait for.
func (r *Relay) Flush(ctx context.Context) error {
	for {
		r.mutex.Lock()
		delivering := r.delivering != 0
		copies := make([]*copier, 0, len(r.copies))
		for _, copying := range r.copies {
			copies = append(copies, copying)
		}
		progressed := r.progressed
		r.mutex.Unlock()
		pending := false
		for _, copying := range copies {
			pending = pending || (delivering && copying.behind())
		}
		if !pending {
			return nil
		}
		select {
		case <-progressed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// changeLocked wakes every copy that waits for a change.
func (r *Relay) changeLocked() {
	close(r.changed)
	r.changed = make(chan struct{})
}

// copier copies one pair's log.
type copier struct {
	relay    *Relay
	pair     runs.Pair
	follower *runlog.Follower

	// under the relay's mutex
	sent      int64 // how far the copy has sent on its generation, for Flush
	sentEnd   bool  // whether its logEnd went out on its generation, for Flush
	stopped   bool  // a final Settled took the copy: it ends at once and leaves the log to the caller
	resend    *int64
	settledAt time.Time

	// the copy's own
	identity       os.FileInfo // the log file the copy read, so a removal never takes a newer fence's
	sentGeneration int64       // the generation offset counts for
	offset         int64       // the next byte to send
	ended          bool        // logEnd went out on sentGeneration
}

// state is what a copy reads of the relay for one step.
type state struct {
	stopped    bool
	generation int64
	resend     *int64
	settledAt  time.Time
	changed    <-chan struct{}
}

func (c *copier) state() state {
	c.relay.mutex.Lock()
	defer c.relay.mutex.Unlock()
	current := state{generation: c.relay.delivering, resend: c.resend, settledAt: c.settledAt, changed: c.relay.changed, stopped: c.stopped}
	c.resend = nil
	if current.generation != 0 && current.generation != c.sentGeneration {
		c.sentGeneration, c.offset, c.ended = current.generation, c.relay.offsets[c.pair.Run], false
		c.sent, c.sentEnd = c.offset, false
	}
	return current
}

// run copies until the log is complete at the leader and settled, or the relay closes.
func (c *copier) run() {
	defer c.relay.wait.Done()
	defer func() { _ = c.follower.Close() }()
	defer func() { // a panic ends this copy, never the agent (CON-001); the log stays for the next process
		_ = recover()
	}()
	for {
		current := c.state()
		if current.stopped || c.relay.closed() { // Close ends the copy between frames: the stop's bound is Flush's
			return
		}
		if current.resend != nil && current.generation == c.sentGeneration {
			c.offset, c.ended = *current.resend, false
		}
		if !current.settledAt.IsZero() && (c.ended || time.Since(current.settledAt) >= c.relay.options.settledBound) {
			c.remove()
			return
		}
		next := waitChange
		if current.generation != 0 {
			next = c.step(current.generation)
		}
		if next == sendMore {
			continue
		}
		if !c.wait(current, next) {
			return
		}
	}
}

// What a step leaves the copy to do next.
const (
	sendMore   = iota // it sent: send on at once
	waitGrowth        // all sent of a log still written: wait for it to grow or complete
	waitChange        // nothing to send, or a send failed: wait for the relay to change
)

// step sends what the log holds beyond the offset, or its logEnd once it is complete.
func (c *copier) step(generation int64) int {
	size, complete, err := c.follower.Wait(context.Background(), -1) // answers at once: every log holds more than -1 bytes
	defer func() { c.report() }()
	switch {
	case err != nil:
		return waitChange
	case size > c.offset:
		data := make([]byte, min(size-c.offset, chunkBytes))
		read, err := c.follower.ReadAt(data, c.offset)
		if err != nil || read == 0 {
			return waitChange
		}
		if c.identity == nil {
			c.identity, _ = os.Stat(c.relay.options.Logs.Path(c.pair.Run))
		}
		frame := protocol.EncodeLog(protocol.LogBytes{Run: c.pair.Run, Fence: c.pair.Fence, Offset: c.offset, Data: data[:read]})
		if c.relay.options.Sender.SendBinary(generation, frame) != nil {
			return waitChange // the connection changed: the next welcome says where to go on
		}
		c.offset += int64(read)
		c.relay.sent.Add(float64(read))
		return sendMore
	case !complete:
		return waitGrowth
	case c.ended:
		return waitChange
	}
	end := protocol.LogEnd{Type: protocol.TypeLogEnd, Run: c.pair.Run, Fence: c.pair.Fence, Bytes: size}
	if c.relay.options.Sender.Send(generation, end) != nil {
		return waitChange
	}
	c.ended = true
	return sendMore // a settled pair goes now
}

// report publishes how far the copy sent and tells Flush when that changed.
func (c *copier) report() {
	c.relay.mutex.Lock()
	defer c.relay.mutex.Unlock()
	if c.sent == c.offset && c.sentEnd == c.ended {
		return
	}
	c.sent, c.sentEnd = c.offset, c.ended
	close(c.relay.progressed)
	c.relay.progressed = make(chan struct{})
}

// behind says whether the log holds bytes, or a logEnd, the copy has not sent: read from the log
// itself, so a log written just now counts before the copy woke for it.
func (c *copier) behind() bool {
	size, complete, err := c.follower.Wait(context.Background(), -1) // answers at once
	if err != nil {
		return false // housekeeping took it: nothing to wait for
	}
	c.relay.mutex.Lock()
	defer c.relay.mutex.Unlock()
	return size > c.sent || (complete && !c.sentEnd)
}

// wait blocks until the relay changes, a settled bound passes, the relay closes or, for
// waitGrowth, the log grows past the offset or completes; it answers false once the relay closed.
func (c *copier) wait(current state, next int) bool {
	ctx, cancel := c.relay.context()
	defer cancel()
	go func() {
		select {
		case <-current.changed:
			cancel()
		case <-ctx.Done():
		}
	}()
	if !current.settledAt.IsZero() {
		timer := time.AfterFunc(time.Until(current.settledAt.Add(c.relay.options.settledBound)), cancel)
		defer timer.Stop()
	}
	if next == waitGrowth {
		_, _, _ = c.follower.Wait(ctx, c.offset)
	} else {
		<-ctx.Done()
	}
	return !c.relay.closed()
}

// remove removes the pair's log and forgets the copy. It runs after the leader's settled, apart
// from the machine's worker: a log at the run's path that is not the file the copy read belongs to
// a newer fence of the run and stays, and the run's directory goes only when empty (B89).
func (c *copier) remove() {
	current, err := os.Stat(c.relay.options.Logs.Path(c.pair.Run))
	if err == nil && (c.identity == nil || os.SameFile(c.identity, current)) {
		_ = execute.RemoveLog(c.relay.options.Logs.Directory(c.pair.Run)) // a failure leaves it for the next process
	}
	c.relay.mutex.Lock()
	defer c.relay.mutex.Unlock()
	delete(c.relay.copies, c.pair)
	close(c.relay.progressed)
	c.relay.progressed = make(chan struct{})
}
