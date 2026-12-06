// Package relay copies the agent's run logs to the leader (design B89): the agent's file is the
// original, each pair the machine hands it is copied from the leader's offset and sent as binary
// frames on the connection that delivers, `resend` restarts a run's copy at an offset, a welcome
// names where the leader's copies end, `logEnd` goes once the pair's log is complete, and the log
// is removed once the leader wants no more of it. A pair's log is known by the pair, never by the
// run's path alone: the executor says when its fresh log opened and with what length it ended, a
// restored pair's log is final on disk. Nothing is queued but what a copy reads: a slow server
// stalls the copy, never the runner.
package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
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
// at the agent's directory, so a copy wakes on the writer's growth; Emitter, optional, says how each
// copy ended; Registerer and Namespace, optional together, take its metric.
type Options struct {
	Logs       *runlog.Logs
	Sender     Sender
	Emitter    wideevent.Emitter
	Registerer prometheus.Registerer
	Namespace  string
	// settledBound is settledBound's value; the tests shorten it.
	settledBound time.Duration
}

// Relay copies the logs of the pairs the machine hands it. It is safe for concurrent use.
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
	logged     map[runs.Pair]*logState // what the executor said of a pair before its Follow came
	gone       map[runs.Pair]bool      // pairs a final Settled took while their execution may still open and end their log
	changed    chan struct{}           // closed and replaced at every change a copy waits for
	progressed chan struct{}           // closed and replaced whenever a copy's backlog changed: Flush waits on it
}

// logState is what is known of a pair's log: opened, with the file the executor opened for it (or
// the restored file) held open, and its length once ended, -1 before. Holding the file keeps its
// identity (a removed file's inode number is reused at once on Linux) and is what the copy reads,
// never the run's path, which a newer pair may have taken.
type logState struct {
	opened   bool
	file     *os.File    // nil when the file was gone already: then nothing is read or removed
	identity os.FileInfo // file's
	openErr  error       // why file is nil after Opened, for the copy's wide event
	ended    int64
}

// openLogState opens the pair's file at the run's path into log.
func (r *Relay) openLogState(run uuid.UUID, log *logState) {
	file, err := os.Open(r.options.Logs.Path(run))
	if err != nil {
		log.openErr = err
		return
	}
	identity, err := file.Stat()
	if err != nil {
		_ = file.Close()
		log.openErr = err
		return
	}
	log.file, log.identity = file, identity
}

// closeLogState lets the pair's file go.
func closeLogState(log *logState) {
	if log.file != nil {
		_ = log.file.Close()
	}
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
		options: options, sent: sent, closing: make(chan struct{}), offsets: map[uuid.UUID]int64{}, copies: map[runs.Pair]*copier{},
		logged: map[runs.Pair]*logState{}, gone: map[runs.Pair]bool{}, changed: make(chan struct{}), progressed: make(chan struct{}),
	}, nil
}

// Follow makes the pair's log the relay's to copy until Settled (the machine's Follow). restored
// says the agent restored the pair with its kept outcome after a restart: its log is final on disk
// at the length it has. Otherwise the copy reads only once the executor opened the pair's fresh log
// (Opened) and counts the log complete at the length Ended names, whatever the run's path held
// before; Opened and Ended may come before Follow.
func (r *Relay) Follow(pair runs.Pair, restored bool) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.copies[pair] != nil || r.closed() {
		return
	}
	known := r.logged[pair]
	delete(r.logged, pair)
	if known == nil {
		known = &logState{ended: -1}
	}
	if restored {
		known.opened, known.ended = true, 0
		r.openLogState(pair.Assignment, known)
		if known.identity != nil {
			known.ended = known.identity.Size()
		}
	}
	copying := &copier{relay: r, pair: pair, log: *known, sentGeneration: -1}
	r.copies[pair] = copying
	r.wait.Add(1)
	go copying.run()
}

// Opened says the executor opened the pair's fresh log at the run's path (execute.LogEvents). It
// is called right after the open, before the executor writes, so the file at the path now is the
// pair's: its identity is taken here, and a copy reads, and its removal takes, only that file.
func (r *Relay) Opened(run uuid.UUID, fence int64) {
	var opened logState
	r.openLogState(run, &opened)
	r.logEvent(runs.Pair{Assignment: run, Fence: fence}, func(log *logState) {
		closeLogState(log) // an Opened twice keeps the later file
		log.opened, log.file, log.identity, log.openErr = true, opened.file, opened.identity, opened.openErr
	}, false)
}

// Ended says the executor closed the pair's log, size its length the outcome names
// (execute.LogEvents); Opened came before it.
func (r *Relay) Ended(run uuid.UUID, fence int64, size int64) {
	r.logEvent(runs.Pair{Assignment: run, Fence: fence}, func(log *logState) { log.ended = size }, true)
}

func (r *Relay) logEvent(pair runs.Pair, change func(log *logState), ending bool) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if r.gone[pair] { // a final Settled came first: nothing will come for what the event holds
		var dropped logState
		change(&dropped)
		closeLogState(&dropped)
		if ending {
			delete(r.gone, pair) // Ended is the pair's last event
		}
		return
	}
	if copying := r.copies[pair]; copying != nil {
		change(&copying.log)
		r.changeLocked()
		return
	}
	known := r.logged[pair]
	if known == nil {
		known = &logState{ended: -1}
		r.logged[pair] = known
	}
	change(known)
}

// Settled says the leader wants no more of the pair's log, and why (the machine's Settled). After
// the leader's `settled` (runs.EndSettled) a cancelled run's tail and logEnd are still owed: the
// copy runs on to its logEnd, within settledBound, then its log is removed. After a retire or an
// abandonment the leader takes nothing more: the copy stops and the log is removed before Settled
// returns, since the run's next pair writes the same path (B89). An unknown pair is ignored.
func (r *Relay) Settled(pair runs.Pair, why runs.Ending) {
	r.mutex.Lock()
	if known := r.logged[pair]; known != nil {
		closeLogState(known)
		delete(r.logged, pair)
	}
	copying := r.copies[pair]
	if copying == nil {
		r.mutex.Unlock()
		return
	}
	if why == runs.EndSettled {
		if copying.settledAt.IsZero() {
			copying.settledAt = time.Now()
			r.changeLocked()
		}
		r.mutex.Unlock()
		return
	}
	r.forgetLocked(copying)
	copying.stopped = true
	if copying.log.ended < 0 { // the execution may still open or end its log: those events go
		r.gone[pair] = true
	}
	identity := copying.log.identity
	r.changeLocked()
	r.mutex.Unlock()
	// Short, since the run's next pair waits for it: the copy is told to stop, never awaited (a send
	// it is in may take the socket's write bound); bytes it still sends are an older fence's, which
	// the leader drops (B89). Only the pair's own file goes, the one it holds; a pair whose log was
	// never opened leaves the path to its execution, which replaces what is there, or to the next
	// start's orphan sweep. A removal that fails leaves the file to those too.
	if identity == nil {
		return
	}
	if current, err := os.Stat(r.options.Logs.Path(pair.Assignment)); err == nil && os.SameFile(identity, current) {
		_ = execute.RemoveLog(r.options.Logs.Directory(pair.Assignment))
	}
}

// Welcomed reads where the leader's copies end (`welcome.assignments[].logBytes`); nothing is sent
// before the connection delivers.
func (r *Relay) Welcomed(welcome protocol.Welcome) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.welcomed, r.delivering = welcome.Generation, 0
	r.offsets = map[uuid.UUID]int64{}
	for _, assignment := range welcome.Assignments {
		r.offsets[assignment.Assignment] = assignment.LogBytes
	}
	r.changeLocked()
}

// Deliver says the welcomed connection delivers: every copy sends on, from the leader's offset where
// the welcome named one (a redelivered assignment), else from where it was (a run the agent holds:
// a gap is answered by the leader's `resend`, B89).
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
		if pair.Assignment == resend.Assignment {
			copying.resend = &resend.Offset
		}
	}
	r.changeLocked()
	return nil
}

// Flush waits until every copy has sent what its log holds, and its logEnd once complete, on the
// connection that delivers, or ctx ends: the agent's stop calls it within B86's bound while its
// socket still delivers, so a run's last bytes go out with its last frames. A log not flushed
// stays: a kept outcome's pair is followed again at the next start, a settled run's tail goes with
// the orphans (B89). Without a delivering connection there is nothing to wait for.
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

// Close ends every copy and waits for them; a log not removed yet stays for the next process.
func (r *Relay) Close() {
	r.close.Do(func() { close(r.closing) })
	r.wait.Wait()
	r.mutex.Lock()
	defer r.mutex.Unlock()
	for pair, known := range r.logged {
		closeLogState(known)
		delete(r.logged, pair)
	}
	clear(r.gone)
}

func (r *Relay) closed() bool {
	select {
	case <-r.closing:
		return true
	default:
		return false
	}
}

// changeLocked wakes every copy that waits for a change.
func (r *Relay) changeLocked() {
	close(r.changed)
	r.changed = make(chan struct{})
}

// progressLocked tells Flush that a copy's backlog changed.
func (r *Relay) progressLocked() {
	close(r.progressed)
	r.progressed = make(chan struct{})
}

// forgetLocked takes the copy out of the relay, if it is still there: nothing waits for it any more.
func (r *Relay) forgetLocked(copying *copier) {
	if r.copies[copying.pair] == copying {
		delete(r.copies, copying.pair)
		r.progressLocked()
	}
}

// copier copies one pair's log.
type copier struct {
	relay *Relay
	pair  runs.Pair

	// under the relay's mutex
	log       logState // what the executor said of the pair's log, or its restore
	sent      int64    // how far the copy has sent on its generation, for Flush
	sentEnd   bool     // whether its logEnd went out on its generation, for Flush
	stopped   bool     // a final Settled took the copy: it ends at once and leaves the log to the caller
	resend    *int64
	settledAt time.Time

	// the copy's own
	follower       *runlog.Follower // the run's log entry, for its growth only: the bytes come from log.file
	sentGeneration int64            // the generation offset counts for
	offset         int64            // the next byte to send
	ended          bool             // logEnd went out on sentGeneration
	copied         int64            // bytes sent in all, for its wide event
}

// state is what a copy reads of the relay for one step.
type state struct {
	stopped    bool
	generation int64
	resend     *int64
	settledAt  time.Time
	log        logState
	changed    <-chan struct{}
}

func (c *copier) state() state {
	c.relay.mutex.Lock()
	defer c.relay.mutex.Unlock()
	current := state{
		generation: c.relay.delivering, resend: c.resend, settledAt: c.settledAt, log: c.log, changed: c.relay.changed, stopped: c.stopped,
	}
	c.resend = nil
	if current.generation != 0 && current.generation != c.sentGeneration {
		c.sentGeneration, c.ended = current.generation, false
		if offset, named := c.relay.offsets[c.pair.Assignment]; named {
			c.offset = offset // a redelivered assignment: the leader's copy ends there
		}
		c.sent, c.sentEnd = c.offset, false
	}
	return current
}

// run copies until the log is complete at the leader and settled, or the relay closes; how it ended
// goes on a wide event.
func (c *copier) run() {
	we := wideevent.Begin(c.relay.options.Emitter, "relay.copy")
	we.String("assignment.id", c.pair.Assignment.String())
	ending := "closed"
	defer c.relay.wait.Done()
	defer func() {
		if c.follower != nil {
			_ = c.follower.Close()
		}
		c.relay.mutex.Lock()
		closeLogState(&c.log)
		c.relay.mutex.Unlock()
	}()
	defer func() {
		recovered := recover() // a panic ends this copy, never the agent (CON-001); the log stays for the next process
		c.relay.mutex.Lock()
		c.relay.forgetLocked(c) // nothing waits for a copy that ended, Flush neither
		c.relay.mutex.Unlock()
		we.String("relay.ending", ending).Int64("relay.bytes", c.copied).Int64("relay.fence", c.pair.Fence)
		c.relay.mutex.Lock()
		openErr := c.log.openErr
		c.relay.mutex.Unlock()
		if openErr != nil && recovered == nil {
			we.Failure(fmt.Errorf("relay: the pair's log could not be opened: %w", openErr)).Emit()
			return
		}
		if recovered != nil {
			we.Failure(fmt.Errorf("relay: the copy panicked: %v", recovered)).Emit()
			return
		}
		we.Success().Emit()
	}()
	ending = c.copy()
}

// copy is run's loop; it answers why the copy ended.
func (c *copier) copy() string {
	for {
		current := c.state()
		switch {
		case current.stopped:
			return "final_settled"
		case c.relay.closed(): // Close ends the copy between frames: the stop's bound is Flush's
			return "closed"
		}
		if current.resend != nil && current.generation == c.sentGeneration {
			c.offset, c.ended = *current.resend, false
		}
		if !current.settledAt.IsZero() && (c.ended || time.Since(current.settledAt) >= c.relay.options.settledBound) {
			c.remove(current.log)
			if c.ended {
				return "settled_ended"
			}
			return "settled_bound"
		}
		next := waitChange
		if current.generation != 0 && current.log.opened {
			next = c.step(current.generation, current.log)
		}
		if next == sendMore {
			continue
		}
		c.wait(current, next)
	}
}

// What a step leaves the copy to do next.
const (
	sendMore   = iota // it sent: send on at once
	waitGrowth        // all sent of a log still written: wait for it to grow
	waitChange        // nothing to send, or a send failed: wait for the relay to change
)

// step sends what the pair's log holds beyond the offset, up to its length once ended, or its logEnd
// once all of that is sent.
func (c *copier) step(generation int64, log logState) int {
	defer c.report()
	if log.file == nil {
		return waitChange // the pair's file was gone at its open: nothing to copy
	}
	if c.follower == nil {
		follower, err := c.relay.options.Logs.Follow(c.pair.Assignment)
		if err != nil {
			return waitChange // housekeeping took it: nothing to copy
		}
		c.follower = follower
	}
	information, err := log.file.Stat() // the pair's own file, whoever holds the path now
	if err != nil {
		return waitChange
	}
	size := information.Size()
	if log.ended >= 0 {
		size = min(size, log.ended) // the outcome names only a durable prefix: nothing beyond it goes
	}
	switch {
	case size > c.offset:
		return c.send(generation, log.file, size)
	case log.ended < 0:
		return waitGrowth
	case c.ended:
		return waitChange
	}
	end := protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: c.pair.Assignment, Fence: c.pair.Fence, Bytes: log.ended}
	if c.relay.options.Sender.Send(generation, end) != nil {
		return waitChange
	}
	c.ended = true
	return sendMore // a settled pair goes now
}

// send sends one frame of the pair's file from the offset, at most up to size.
func (c *copier) send(generation int64, file *os.File, size int64) int {
	data := make([]byte, min(size-c.offset, chunkBytes))
	read, err := file.ReadAt(data, c.offset)
	if read == 0 {
		return waitChange
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return waitChange
	}
	frame := protocol.EncodeLog(protocol.LogBytes{Assignment: c.pair.Assignment, Fence: c.pair.Fence, Offset: c.offset, Data: data[:read]})
	if c.relay.options.Sender.SendBinary(generation, frame) != nil {
		return waitChange // the connection changed: the next welcome says where to go on
	}
	c.offset += int64(read)
	c.copied += int64(read)
	c.relay.sent.Add(float64(read))
	return sendMore
}

// report publishes how far the copy sent and tells Flush when that changed.
func (c *copier) report() {
	c.relay.mutex.Lock()
	defer c.relay.mutex.Unlock()
	if c.sent == c.offset && c.sentEnd == c.ended {
		return
	}
	c.sent, c.sentEnd = c.offset, c.ended
	c.relay.progressLocked()
}

// behind says whether the pair's log holds bytes, or a logEnd, the copy has not sent: read from the
// log and the executor's word, so a log written just now counts before the copy woke for it.
func (c *copier) behind() bool {
	c.relay.mutex.Lock()
	log, sent, sentEnd := c.log, c.sent, c.sentEnd
	c.relay.mutex.Unlock()
	switch {
	case !log.opened:
		return false // not opened yet: nothing to send
	case log.file == nil:
		return false // its file could not be opened: nothing will be sent, said on the copy's event
	case log.ended >= 0:
		return log.ended > sent || !sentEnd
	}
	information, err := log.file.Stat()
	return err == nil && information.Size() > sent
}

// wait blocks until the relay changes, a settled bound passes, the relay closes or, for
// waitGrowth, the log grows past the offset.
func (c *copier) wait(current state, next int) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { // the one watcher of the wait: a change, the relay's close, or the wait's end
		select {
		case <-current.changed:
		case <-c.relay.closing:
		case <-ctx.Done():
		}
		cancel()
	}()
	if !current.settledAt.IsZero() {
		timer := time.AfterFunc(time.Until(current.settledAt.Add(c.relay.options.settledBound)), cancel)
		defer timer.Stop()
	}
	if next == waitGrowth && c.follower != nil {
		_, _, _ = c.follower.Wait(ctx, c.offset)
		return
	}
	<-ctx.Done()
}

// remove removes the pair's log. It runs after the leader's settled, apart from the machine's
// worker: only the pair's file goes, the one the executor opened (or the restored one), held open
// so its identity is its own. A log at the
// run's path that is not that file belongs to a newer pair of the run, maybe with its writer open,
// and stays; a pair whose log was never opened removes nothing and leaves the path to the next
// start's orphan sweep; the run's directory goes only when empty (B89).
func (c *copier) remove(log logState) {
	if log.identity == nil {
		return
	}
	current, err := os.Stat(c.relay.options.Logs.Path(c.pair.Assignment))
	if err == nil && os.SameFile(log.identity, current) {
		// A removal that fails leaves the file to the start's orphan sweep or the run's next execution.
		_ = execute.RemoveLog(c.relay.options.Logs.Directory(c.pair.Assignment))
	}
}
