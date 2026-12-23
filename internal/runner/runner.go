//go:build linux

// Package runner is `builder runner`, PID 1 of every sandbox (design B87): it takes one job from
// the agent over the frame protocol (internal/runner/protocol), runs its command, reaps every
// process of the sandbox, and reports the command's end only after every other process is gone
// and the output is drained. It is Linux only; nothing in it is a stage or a metric (the agent
// times the handoff).
package runner

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/govengers/builder/internal/runner/protocol"
)

// SocketPath is where the agent listens for the runner (B87); WorkspaceDirectory is the command's
// working directory (B90).
const (
	SocketPath         = "/run/builder/agent.sock"
	WorkspaceDirectory = "/workspace"
	// CgroupDirectory is the sandbox's own cgroup as the runner sees it, in a cgroup namespace
	// of the container's own (B148).
	CgroupDirectory = "/sys/fs/cgroup"
)

// defaultDrainBound is B87's bound on the kill, the reaping and the drain after the command's end;
// defaultWriteBound bounds every write to the agent, whose stalled reader is a lost connection.
const (
	defaultDrainBound = 5 * time.Second
	defaultWriteBound = 5 * time.Second
)

// Others ends every process of the sandbox but the runner.
type Others interface {
	// Kill sends SIGKILL to every other process; false when none was left to signal.
	Kill() (bool, error)
}

// Options configure the runner.
type Options struct {
	Connection  net.Conn      // the agent's connection, dialled; the runner closes it
	Directory   string        // the command's working directory
	Environment []string      // the container's fixed environment (B90), the job's is added
	Others      Others        // production: NamespaceKiller
	Cgroup      string        // the runner's own cgroup, production: CgroupDirectory; empty: its evidence is unknown
	OOMScore    *OOMScore     // production: Harden's; nil: the job starts as the runner is
	DrainBound  time.Duration // default 5 s (B87)
	WriteBound  time.Duration // default 5 s
}

// Runner takes one job and outlives its command until the agent releases it.
type Runner struct {
	options   Options
	writeLock sync.Mutex // frames of the main loop and of the output pump never interleave
	// deadlineLock orders the write deadline the next frame sets against the drain's cut-off,
	// so no output frame ever gets a deadline past it.
	deadlineLock sync.Mutex
	outputCutoff time.Time // zero until the drain's bound is known
}

// New checks the options.
func New(options *Options) (*Runner, error) {
	if options == nil || options.Connection == nil || options.Others == nil || options.Directory == "" {
		return nil, errors.New("runner: Connection, Others and Directory are required")
	}
	resolved := *options
	resolved.Environment = append([]string(nil), options.Environment...)
	if resolved.DrainBound == 0 {
		resolved.DrainBound = defaultDrainBound
	}
	if resolved.WriteBound == 0 {
		resolved.WriteBound = defaultWriteBound
	}
	if resolved.DrainBound < 0 || resolved.WriteBound < 0 {
		return nil, fmt.Errorf("runner: DrainBound %s or WriteBound %s is negative", resolved.DrainBound, resolved.WriteBound)
	}
	return &Runner{options: resolved}, nil
}

// received is one frame from the agent, or the end of its connection.
type received struct {
	message protocol.Message
	err     error
}

// errConnectionEnded is the agent's connection ending, by a close, a broken frame or an error.
var errConnectionEnded = errors.New("the agent's connection ended")

// Run takes the job, runs it and returns once the agent released the runner or its connection
// ended. It takes every signal of the process for its lifetime (B87) and closes the connection.
// nil means the runner may exit 0: released, or the connection ended after `exited`.
func (r *Runner) Run(ctx context.Context) error {
	children := make(chan os.Signal, 1)
	signal.Notify(children, syscall.SIGCHLD)
	// Every other catchable signal is taken and dropped: as PID 1 of its namespace the runner
	// receives from inside only what it handles, and nothing reads this channel, so each one
	// ends in a full buffer (signal.Notify never blocks). signal.Ignore is not used: an ignored
	// SIGCHLD would make the kernel reap the command and lose its status.
	discarded := make(chan os.Signal, 1)
	signal.Notify(discarded)
	defer signal.Stop(discarded)
	defer signal.Stop(children)

	defer func() { _ = r.options.Connection.Close() }() // the end of the runner's only peer; nothing to report to
	frames := make(chan received)
	stopped := make(chan struct{})
	defer close(stopped)
	go r.readFrames(frames, stopped)

	loop := &eventLoop{runner: r, frames: frames, children: children}
	return loop.run(ctx)
}

// readFrames hands every frame of the agent to the loop until the connection ends.
func (r *Runner) readFrames(frames chan<- received, stopped <-chan struct{}) {
	deliver := func(incoming received) bool {
		select {
		case frames <- incoming:
			return true
		case <-stopped:
			return false
		}
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			deliver(received{err: fmt.Errorf("%w: reader panicked: %v", errConnectionEnded, recovered)})
		}
	}()
	for {
		frame, err := protocol.ReadFrame(r.options.Connection)
		if err != nil {
			deliver(received{err: fmt.Errorf("%w: %w", errConnectionEnded, err)})
			return
		}
		message, err := protocol.DecodeFromAgent(frame)
		if err != nil {
			deliver(received{err: fmt.Errorf("%w: %w", errConnectionEnded, err)})
			return
		}
		if !deliver(received{message: message}) {
			return
		}
	}
}

// send writes one message of the loop to the agent within the write bound.
func (r *Runner) send(message protocol.Message) error {
	return r.write(message, false)
}

// sendOutput writes one piece of output within the write bound and never past the drain's cut-off.
func (r *Runner) sendOutput(output protocol.Output) error {
	return r.write(output, true)
}

func (r *Runner) write(message protocol.Message, isOutput bool) error {
	frame, err := protocol.Encode(message)
	if err != nil {
		return err
	}
	r.writeLock.Lock()
	defer r.writeLock.Unlock()
	if err := r.setWriteDeadline(isOutput); err != nil {
		return fmt.Errorf("%w: %w", errConnectionEnded, err)
	}
	if err := protocol.WriteFrame(r.options.Connection, frame); err != nil {
		return fmt.Errorf("%w: %w", errConnectionEnded, err)
	}
	return nil
}

func (r *Runner) setWriteDeadline(isOutput bool) error {
	r.deadlineLock.Lock()
	defer r.deadlineLock.Unlock()
	deadline := time.Now().Add(r.options.WriteBound)
	if isOutput && !r.outputCutoff.IsZero() && r.outputCutoff.Before(deadline) {
		deadline = r.outputCutoff
	}
	return r.options.Connection.SetWriteDeadline(deadline)
}

// cutOutputAt ends every output write at the drain's bound, a pending one included: a write
// deadline applies to writes already waiting.
func (r *Runner) cutOutputAt(cutoff time.Time) error {
	r.deadlineLock.Lock()
	defer r.deadlineLock.Unlock()
	r.outputCutoff = cutoff
	return r.options.Connection.SetWriteDeadline(cutoff)
}
