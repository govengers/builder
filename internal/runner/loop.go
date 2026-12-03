//go:build linux

package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/govengers/builder/internal/runner/protocol"
)

// eventLoop is the runner's one thread of decisions: frames, the children's ends and timers
// arrive here one at a time, so no state of the job is shared.
type eventLoop struct {
	runner   *Runner
	frames   <-chan received
	children <-chan os.Signal
}

// errReleased ends the loop early because the agent released the runner: not a failure.
var errReleased = errors.New("released by the agent")

// run is B87's order: hello, the job, its start, the command's end, the kill of every other
// process, the bounded drain, `exited`, then the wait for `release`.
func (l *eventLoop) run(ctx context.Context) error {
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
	command, err := start(job, l.runner.options.Directory, l.runner.options.Environment)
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
	pumped := l.runner.pumpOutput(command.output)
	exited, err := l.awaitCommand(ctx, command)
	if err != nil {
		l.endEverything(command)
		if errors.Is(err, errReleased) {
			return nil
		}
		return err
	}
	if err := l.finish(command, exited, pumped); err != nil {
		return err
	}
	return l.awaitRelease(ctx)
}

// finish kills and reaps every other process and drains the output, both within the bound
// counted from the command's end, then sends `exited`.
func (l *eventLoop) finish(command *command, exited protocol.Exited, pumped <-chan pumpResult) error {
	deadline := time.Now().Add(l.runner.options.DrainBound)
	if err := command.output.SetReadDeadline(deadline); err != nil {
		return fmt.Errorf("bound the drain: %w", err)
	}
	l.endTheRest(deadline)
	result := <-pumped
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
	return l.runner.send(exited)
}

// awaitJob answers probes until the job arrives.
func (l *eventLoop) awaitJob(ctx context.Context) (protocol.Job, error) {
	for {
		select {
		case <-ctx.Done():
			return protocol.Job{}, ctx.Err()
		case <-l.children:
			reapAll(noCommand)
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

// awaitCommand reaps until the command has ended, carrying out `stop` meanwhile.
func (l *eventLoop) awaitCommand(ctx context.Context, command *command) (protocol.Exited, error) {
	var grace <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return protocol.Exited{}, ctx.Err()
		case <-l.children:
			if collected := reapAll(command.pid); collected.commandEnded {
				return exitedOf(collected.commandStatus), nil
			}
		case <-grace:
			command.signal(syscall.SIGKILL)
		case incoming := <-l.frames:
			if incoming.err != nil {
				return protocol.Exited{}, incoming.err
			}
			switch message := incoming.message.(type) {
			case protocol.Stop:
				if grace == nil {
					command.signal(syscall.SIGTERM)
					grace = time.After(time.Duration(message.GraceSeconds) * time.Second)
				}
			case protocol.Release:
				return protocol.Exited{}, errReleased
			default:
				if err := l.answer(message); err != nil {
					return protocol.Exited{}, err
				}
			}
		}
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
			reapAll(noCommand)
		case incoming := <-l.frames:
			if incoming.message == nil {
				return nil // the connection ended after `exited` or `failed`: the runner's work is done
			}
			switch message := incoming.message.(type) {
			case protocol.Release:
				return nil
			case protocol.Stop:
				// The command has ended; a late stop has nothing left to stop.
			default:
				if err := l.answer(message); err != nil {
					return err
				}
			}
		}
	}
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
			reapAll(noCommand)
			return
		}
		if reapAll(noCommand).count > 0 {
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
