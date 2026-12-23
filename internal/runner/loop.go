//go:build linux

package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"syscall"
	"time"

	"github.com/govengers/builder/internal/cgroup"
	"github.com/govengers/builder/internal/runner/protocol"
)

// eventLoop is the runner's one thread of decisions: frames, the children's ends and timers
// arrive here one at a time, so no state of the job is shared.
type eventLoop struct {
	runner      *Runner
	frames      <-chan received
	children    <-chan os.Signal
	pumpedEarly *pumpResult // the pump's result when it ended before the command
	opened      func()      // a test's hook between the directory's open and the start; nil otherwise
}

// errReleased ends the loop early because the agent released the runner: not a failure.
var errReleased = errors.New("released by the agent")

// run is B87's order: hello, the job, its start, the command's end, the kill of every other
// process, the bounded drain, `exited`, then the wait for `release`.
func (l *eventLoop) run(ctx context.Context) error {
	// The loop keeps the thread that starts the command: only that thread may detach the command
	// when it makes itself the runner's tracee (reapAll). The thread ends with the goroutine.
	runtime.LockOSThread()
	if err := l.runner.send(protocol.Hello{Version: protocol.Version, PID: os.Getpid()}); err != nil {
		return err
	}
	job, err := l.awaitJob(ctx)
	if errors.Is(err, errReleased) {
		return nil
	}
	if err != nil {
		return err
	}
	counted := readCounters(cgroupOnly(l.runner.options.Cgroup)) // before the command (B133)
	command, err := l.start(job)
	if err != nil {
		if err := l.runner.send(protocol.Failed{Reason: err.Error()}); err != nil {
			return err
		}
		return l.awaitRelease(ctx)
	}
	if err := l.runner.send(protocol.Started{PID: command.pid, At: command.startedAt}); err != nil {
		l.endEverything(command)
		return err
	}
	if command.unraised != nil {
		if err := l.runner.send(protocol.Output(fmt.Sprintf("builder runner: %v\n", command.unraised))); err != nil {
			l.endEverything(command)
			return err
		}
	}
	pumped := l.runner.pumpOutput(command.output)
	exited, err := l.awaitCommand(ctx, command, pumped)
	if err != nil {
		l.endEverything(command)
		if errors.Is(err, errReleased) {
			return nil
		}
		return err
	}
	if err := l.finish(command, exited, pumped, counted); err != nil {
		return err
	}
	return l.awaitRelease(ctx)
}

// finish kills and reaps every other process and drains the output, both within the bound
// counted from the command's end, then reads the cgroup's evidence and sends `exited`.
func (l *eventLoop) finish(command *command, exited protocol.Exited, pumped <-chan pumpResult, baseline cgroup.Counters) error {
	deadline := time.Now().Add(l.runner.options.DrainBound)
	if err := command.output.SetReadDeadline(deadline); err != nil {
		return fmt.Errorf("bound the drain: %w", err)
	}
	if err := l.runner.cutOutputAt(deadline); err != nil {
		return fmt.Errorf("%w: bound the drain's writes: %w", errConnectionEnded, err)
	}
	l.endTheRest(deadline)
	result := l.pumpResult(pumped)
	_ = command.output.Close() // the pump has ended; nothing reads the pipe any more
	if result.err != nil {
		return result.err
	}
	exited.Cut = result.cut
	if result.cut {
		line := fmt.Sprintf("builder runner: the output was cut %s after the command's end: a process still held it open\n", l.runner.options.DrainBound)
		if err := l.runner.send(protocol.Output(line)); err != nil {
			return err
		}
	}
	exited.Evidence = readEvidence(cgroupOnly(l.runner.options.Cgroup), baseline) // after the last kill (B148)
	return l.runner.send(exited)
}

// pumpResult is how the pump ended, early or now.
func (l *eventLoop) pumpResult(pumped <-chan pumpResult) pumpResult {
	if l.pumpedEarly != nil {
		return *l.pumpedEarly
	}
	return <-pumped
}

// awaitJob answers probes until the job arrives.
func (l *eventLoop) awaitJob(ctx context.Context) (protocol.Job, error) {
	for {
		select {
		case <-ctx.Done():
			return protocol.Job{}, ctx.Err()
		case <-l.children:
			reapAll(noCommand, waitForAnyChild)
		case incoming := <-l.frames:
			if incoming.err != nil {
				return protocol.Job{}, incoming.err
			}
			switch message := incoming.message.(type) {
			case protocol.Job:
				return message, nil
			case protocol.Release:
				return protocol.Job{}, errReleased
			default:
				if err := l.answer(message); err != nil {
					return protocol.Job{}, err
				}
			}
		}
	}
}

// awaitCommand reaps until the command has ended, carrying out `stop` meanwhile. A pump that
// ended early on a failed write is a lost connection; one that reached the pipe's end early
// leaves its result for finish.
func (l *eventLoop) awaitCommand(ctx context.Context, command *command, pumped <-chan pumpResult) (protocol.Exited, error) {
	var grace <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return protocol.Exited{}, ctx.Err()
		case result := <-pumped:
			if result.err != nil {
				return protocol.Exited{}, result.err
			}
			l.pumpedEarly, pumped = &result, nil
		case <-l.children:
			if collected := reapAll(command.pid, waitForAnyChild); collected.commandEnded {
				return exitedOf(collected.commandStatus), nil
			}
		case <-grace:
			command.signal(syscall.SIGKILL)
		case incoming := <-l.frames:
			if err := l.whileRunning(incoming, command, &grace); err != nil {
				return protocol.Exited{}, err
			}
		}
	}
}

// whileRunning handles a frame while the command runs: the first `stop` sends SIGTERM and arms
// the grace, `release` ends the job early.
func (l *eventLoop) whileRunning(incoming received, command *command, grace *<-chan time.Time) error {
	if incoming.err != nil {
		return incoming.err
	}
	switch message := incoming.message.(type) {
	case protocol.Stop:
		if *grace == nil {
			command.signal(syscall.SIGTERM)
			command.signal(syscall.SIGCONT) // a stopped command gets to handle its SIGTERM
			*grace = time.After(time.Duration(message.GraceSeconds) * time.Second)
		}
		return nil
	case protocol.Release:
		return errReleased
	default:
		return l.answer(message)
	}
}

// awaitRelease answers probes after `exited` or `failed` until the agent releases the runner or
// its connection ends; it starts nothing.
func (l *eventLoop) awaitRelease(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.children:
			reapAll(noCommand, waitForAnyChild)
		case incoming := <-l.frames:
			if incoming.message == nil {
				return endAfterCompletion(incoming.err)
			}
			switch message := incoming.message.(type) {
			case protocol.Release:
				return nil
			case protocol.Stop:
				// The command has ended; a late stop has nothing left to stop.
			default:
				if err := l.answer(message); err != nil {
					return endAfterCompletion(err)
				}
			}
		}
	}
}

// endAfterCompletion is the connection's end after `exited` or `failed` (B87's exit codes): a
// close, a reset or a failed write ends the runner's work (exit 0), a frame that breaks the
// protocol, is cut short or is a second job is still a fault of the peer (exit 1).
func endAfterCompletion(err error) error {
	if errors.Is(err, protocol.ErrBroken) || errors.Is(err, protocol.ErrTooLarge) || errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}
	return nil
}

// answer handles the frames every phase treats alike: a probe is echoed at once, a second job
// breaks the protocol (B87: the runner takes one job), and a stop before the job is dropped.
func (l *eventLoop) answer(message protocol.Message) error {
	switch typed := message.(type) {
	case protocol.Probe:
		return l.runner.send(protocol.Echo(typed))
	case protocol.Job:
		return fmt.Errorf("%w: %w: a second job", errConnectionEnded, protocol.ErrBroken)
	default:
		return nil
	}
}

// endTheRest kills every process but the runner and reaps them until none is left or the
// deadline passes; a process in uninterruptible sleep outlives the deadline and the agent's
// reads see it (B88's slow path).
func (l *eventLoop) endTheRest(deadline time.Time) {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for {
		more, err := l.runner.options.Others.Kill()
		if err != nil || !more {
			reapAll(noCommand, waitForAnyChild)
			return
		}
		if reapAll(noCommand, waitForAnyChild).count > 0 {
			continue // look again at once: when nothing is left, no SIGCHLD would wake the wait below
		}
		select {
		case <-l.children:
		case <-timer.C:
			return
		}
	}
}

// endEverything ends the job early, on `release` or the end of the agent's connection before
// `exited` (B86: the runner kills every process of its sandbox and exits).
func (l *eventLoop) endEverything(command *command) {
	command.signal(syscall.SIGKILL)
	l.endTheRest(time.Now().Add(l.runner.options.DrainBound))
	_ = command.output.Close() // ends the pump; nothing is drained any more
}

// exitedOf is the command's end as B87 reports it: its exit code, or 128 plus its signal.
func exitedOf(status syscall.WaitStatus) protocol.Exited {
	exited := protocol.Exited{At: time.Now()}
	if status.Signaled() {
		exited.Signal = int(status.Signal())
		exited.Status = signalStatusBase + exited.Signal
		return exited
	}
	exited.Status = status.ExitStatus()
	return exited
}

// signalStatusBase is the shell's convention for a command a signal ended, which M1's verdicts use.
const signalStatusBase = 128

// start starts the job's command in its directory, the workspace or a directory of the tree in it
// (B130), checked first.
func (l *eventLoop) start(job protocol.Job) (*command, error) {
	directory, err := openJobDirectory(l.runner.options.Directory, job.Directory)
	if err != nil {
		return nil, err
	}
	defer func() { _ = directory.Close() }() // the command's chdir is done once startIn returns
	if l.opened != nil {
		l.opened()
	}
	return l.startIn(directory, job)
}

// startIn starts the job's command in the opened directory, through its descriptor: never by the
// job's path, which a component swapped since the open would move (B130).
func (l *eventLoop) startIn(directory *os.File, job protocol.Job) (*command, error) {
	return start(l.runner.options.OOMScore, job, dirPath(directory), l.runner.options.Environment)
}
