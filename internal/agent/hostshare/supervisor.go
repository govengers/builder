package hostshare

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/govengers/builder/internal/process"
)

// SupervisorCommand is the agent's hidden subcommand that supervises one fetch: `builder agent
// fetch-supervisor --held <files> --deadline <seconds> -- git ...`. Internal: only hostshare starts it, and the
// agent's usage does not name it.
const SupervisorCommand = "fetch-supervisor"

// The supervisor's exit codes besides git's own: the deadline passed, the agent went, the
// command line or the start failed.
const (
	supervisorTimedOut   = 124
	supervisorAgentGone  = 125
	supervisorBadRequest = 126
)

// firstHeld is the first descriptor of the files the agent hands the supervisor: the store's lock
// (storeLock) and whatever the fetch's source holds (the server's lock, B117 (6)), which git's
// group inherits. Their number is `--held`.
const firstHeld = 3

// Supervise is the fetch supervisor (B117 (6)), a process of its own beside the agent: it starts
// git in a process group of its own with the files the agent holds for the fetch (firstHeld), and kills that whole group, git's upload-pack and
// pack-objects included, and waits for it, at the deadline or as soon as the agent goes, which its
// standard input (the agent's end of a pipe) tells by its end, and on Linux its parent-death
// signal (SIGTERM, caught) too. So the server's lock is held no longer than the fetch, and never
// past the deadline, whether the agent runs, is stopped or died; only a kill of the supervisor
// itself leaves git's group to run on, which the container's end then covers. It answers its exit
// code: git's, or 124 for the deadline, 125 for the agent gone, 126 for a bad request.
// Run as a process of its own only: it takes descriptor 3 for the lock and closes it.
func Supervise(arguments []string, stdin io.Reader, stderr io.Writer) int {
	asked, err := parseSupervision(arguments)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "builder agent %s: %v\n", SupervisorCommand, err)
		return supervisorBadRequest
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	// The agent's death is a cancellation, never the supervisor's own end: on Linux the kernel
	// sends SIGTERM when the agent's forking thread ends (dieWithParent), and the end of the pipe
	// (the agent's end of it closes with the agent) says so everywhere. Either way the supervisor
	// kills git's group and waits for it before it exits.
	terminated := make(chan os.Signal, 1)
	signal.Notify(terminated, syscall.SIGTERM)
	defer signal.Stop(terminated)
	if err := dieWithParent(); err != nil {
		_, _ = fmt.Fprintf(stderr, "builder agent %s: %v\n", SupervisorCommand, err)
		return supervisorAgentGone
	}
	held := heldFiles(asked.held)
	timer := time.AfterFunc(asked.deadline, func() { cancel(errDeadline) })
	defer timer.Stop()
	watchTheAgent(ctx, cancel, stdin, terminated)
	git := exec.CommandContext(ctx, asked.command[0], asked.command[1:]...) //nolint:gosec // G204: the agent's own git and arguments
	git.Env = os.Environ()
	git.Stdout, git.Stderr = os.Stdout, stderr
	git.ExtraFiles = held
	git.WaitDelay = waitDelay
	group := &process.Group{}
	group.Starts(git) // the context's end kills the whole group, waited for below
	err = process.RunInGroup(git, group)
	for _, file := range held {
		_ = file.Close() // git's group held them; the supervisor's own copies go with it
	}
	switch cause := context.Cause(ctx); {
	case errors.Is(cause, errDeadline):
		return supervisorTimedOut
	case errors.Is(cause, errAgentGone):
		return supervisorAgentGone
	}
	var exited *exec.ExitError
	if errors.As(err, &exited) {
		return exited.ExitCode()
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "builder agent %s: %v\n", SupervisorCommand, err)
		return supervisorBadRequest
	}
	return 0
}

// heldFiles are the count files the agent handed: exactly those, since a descriptor not handed may
// be one the runtime opened itself. Close-on-exec: git gets them by ExtraFiles alone, never by
// leaking.
func heldFiles(count int) []*os.File {
	held := make([]*os.File, 0, count)
	for descriptor := firstHeld; descriptor < firstHeld+count; descriptor++ {
		syscall.CloseOnExec(descriptor)
		held = append(held, os.NewFile(uintptr(descriptor), "a file the agent holds for the fetch"))
	}
	return held
}

// watchTheAgent cancels the fetch when the agent goes: the end of the agent's end of the pipe, or
// SIGTERM, the parent-death signal on Linux.
func watchTheAgent(ctx context.Context, cancel context.CancelCauseFunc, stdin io.Reader, terminated <-chan os.Signal) {
	_ = goRun(func() error { // ends with the agent's pipe; the supervisor's exit does not wait for it
		_, _ = io.Copy(io.Discard, stdin)
		cancel(errAgentGone)
		return nil
	}, func(err error) { cancel(err) })
	_ = goRun(func() error {
		select {
		case <-terminated:
			cancel(errAgentGone)
		case <-ctx.Done():
		}
		return nil
	}, func(err error) { cancel(err) })
}

var (
	errDeadline  = errors.New("the fetch's deadline passed")
	errAgentGone = errors.New("the agent went")
)

// maximumHeld bounds --held: a fetch holds the store's lock and at most its source's.
const maximumHeld = 2

// supervision is what the supervisor's command line asks: the number of files it was handed, the
// deadline and the command.
type supervision struct {
	held     int
	deadline time.Duration
	command  []string
}

// parseSupervision reads `--held <files> --deadline <seconds> -- <command...>`.
func parseSupervision(arguments []string) (supervision, error) {
	if len(arguments) < 6 || arguments[0] != "--held" || arguments[2] != "--deadline" || arguments[4] != "--" {
		return supervision{}, errors.New("usage: --held <files> --deadline <seconds> -- <command...>")
	}
	held, err := strconv.Atoi(arguments[1])
	if err != nil || held < 0 || held > maximumHeld {
		return supervision{}, fmt.Errorf("the number of held files %q is not 0 to %d", arguments[1], maximumHeld)
	}
	seconds, err := strconv.Atoi(arguments[3])
	if err != nil || seconds <= 0 {
		return supervision{}, fmt.Errorf("the deadline %q is no positive number of seconds", arguments[3])
	}
	return supervision{held: held, deadline: time.Duration(seconds) * time.Second, command: arguments[5:]}, nil
}

// goRun runs work on a goroutine of its own and answers its error; a panic is recovered into an
// error (CON-001), handed to failed first.
func goRun(work func() error, failed func(err error)) <-chan error {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				err := fmt.Errorf("hostshare: panic: %v", recovered)
				failed(err)
				done <- err
			}
		}()
		done <- work()
	}()
	return done
}
