package hostshare

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"time"

	"github.com/govengers/builder/internal/process"
)

// SupervisorCommand is the agent's hidden subcommand that supervises one fetch: `builder agent
// fetch-supervisor --deadline <seconds> -- git ...`. Internal: only hostshare starts it, and the
// agent's usage does not name it.
const SupervisorCommand = "fetch-supervisor"

// The supervisor's exit codes besides git's own: the deadline passed, the agent went, the
// command line or the start failed.
const (
	supervisorTimedOut   = 124
	supervisorAgentGone  = 125
	supervisorBadRequest = 126
)

// lockDescriptor is the server's lock, handed to the supervisor as its descriptor 3 (B117 (6)).
const lockDescriptor = 3

// Supervise is the fetch supervisor (B117 (6)), a process of its own beside the agent: it starts
// git in a process group of its own with the server's lock (its own descriptor 3), and kills that
// whole group, git's upload-pack and pack-objects included, at the deadline or as soon as the
// agent goes, which its standard input (the agent's end of a pipe) tells by its end, and on Linux
// its parent-death signal too. So the server's lock is held no longer than the fetch, and never
// past the deadline, whether the agent runs, is stopped or died; only a kill of the supervisor
// itself leaves git's group to run on, which the container's end then covers. It answers its exit
// code: git's, or 124 for the deadline, 125 for the agent gone, 126 for a bad request.
// Run as a process of its own only: it takes descriptor 3 for the lock and closes it.
func Supervise(arguments []string, stdin io.Reader, stderr io.Writer) int {
	deadline, command, err := parseSupervision(arguments)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "builder agent %s: %v\n", SupervisorCommand, err)
		return supervisorBadRequest
	}
	if err := dieWithParent(); err != nil {
		_, _ = fmt.Fprintf(stderr, "builder agent %s: %v\n", SupervisorCommand, err)
		return supervisorBadRequest
	}
	lock := os.NewFile(lockDescriptor, "the server's lock")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	timer := time.AfterFunc(deadline, func() { cancel(errDeadline) })
	defer timer.Stop()
	watched := goRun(func() error { // the agent's end of the pipe closes when it goes
		_, _ = io.Copy(io.Discard, stdin)
		cancel(errAgentGone)
		return nil
	}, func(err error) { cancel(err) })
	_ = watched                                                 // ends with the agent's pipe; the supervisor's exit does not wait for it
	git := exec.CommandContext(ctx, command[0], command[1:]...) //nolint:gosec // G204: the agent's own git and arguments
	git.Env = os.Environ()
	git.Stdout, git.Stderr = os.Stdout, stderr
	if lock != nil {
		git.ExtraFiles = []*os.File{lock}
	}
	git.WaitDelay = waitDelay
	group := &process.Group{}
	group.Starts(git) // the context's end kills the whole group
	dieWithSupervisor(git)
	err = process.RunInGroup(git, group)
	if lock != nil {
		_ = lock.Close() // git's group held it; the supervisor's own copy goes with it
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

var (
	errDeadline  = errors.New("the fetch's deadline passed")
	errAgentGone = errors.New("the agent went")
)

// parseSupervision reads `--deadline <seconds> -- <command...>`.
func parseSupervision(arguments []string) (time.Duration, []string, error) {
	if len(arguments) < 4 || arguments[0] != "--deadline" || arguments[2] != "--" {
		return 0, nil, errors.New("usage: --deadline <seconds> -- <command...>")
	}
	seconds, err := strconv.Atoi(arguments[1])
	if err != nil || seconds <= 0 {
		return 0, nil, fmt.Errorf("the deadline %q is no positive number of seconds", arguments[1])
	}
	return time.Duration(seconds) * time.Second, arguments[3:], nil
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
