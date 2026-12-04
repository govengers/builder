// Package process runs the programs builder drives, git and the container runtime's CLI,
// behind one small seam: the clients take a Runner, main gives them Exec, and their tests give
// them a fake that answers what the program would.
package process

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
)

// Invocation is one run of a program.
type Invocation struct {
	Program     string
	Arguments   []string
	Directory   string    // empty: the server's working directory
	Environment []string  // nil: the server's environment
	Stdin       io.Reader // nil: no input
	Stdout      io.Writer // nil: captured into Result.Stdout
	Stderr      io.Writer // nil: captured into Result.Stderr
	// OwnGroup starts the program in a process group of its own, killed whole when ctx ends: a
	// program whose children do the work (git gc's repack and pack-objects) leaves none of them
	// running behind it. Run returns once the program is reaped and every process that holds its
	// output has gone (B75).
	OwnGroup bool
	// ExtraFiles are handed to the program as descriptors 3 and up, and to every process it
	// starts that keeps them: a lock the program's whole group holds (B75). Every other
	// descriptor of the server is closed on exec.
	ExtraFiles []*os.File
}

// Result is what a program printed where the invocation did not name a writer.
type Result struct {
	Stdout []byte
	Stderr []byte
}

// ExitError is a program that ran and exited with a status other than 0.
type ExitError struct {
	Program  string
	Code     int
	Stderr   string
	Argument string // the first argument, the subcommand, for the message
	// Signal is the signal that ended the program (Code is then -1), nil when it exited: a limit
	// of limit-exec ends it with SIGXCPU or SIGXFSZ (B111).
	Signal os.Signal
	// CPU is the processor time the program and the children it waited for used: a child that a
	// limit ended leaves only this behind when the program itself exits with an error (B111).
	CPU time.Duration
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("%s %s: exit status %d: %s", e.Program, e.Argument, e.Code, strings.TrimSpace(e.Stderr))
}

// Runner runs a program to its end. It answers an *ExitError for a non-zero exit status, ctx's
// error when ctx ended the program, and any other error when the program did not run.
type Runner interface {
	Run(ctx context.Context, invocation Invocation) (Result, error)
}

// The bounds of a captured output: a program that prints more is cut, never buffered without
// a limit.
const (
	maximumCaptured = 4 << 20
	// waitDelay is how long a killed program's pipes may stay open before Run gives up on them.
	waitDelay = 5 * time.Second
)

// Exec runs programs as child processes; a cancelled ctx kills the program.
type Exec struct{}

// Run implements Runner.
func (Exec) Run(ctx context.Context, invocation Invocation) (Result, error) {
	command := exec.CommandContext(ctx, invocation.Program, invocation.Arguments...) //nolint:gosec // G204: the programs and arguments are builder's own
	command.Dir = invocation.Directory
	command.Env = invocation.Environment
	command.Stdin = invocation.Stdin
	command.WaitDelay = waitDelay
	command.ExtraFiles = invocation.ExtraFiles
	var group *Group
	if invocation.OwnGroup {
		group = &Group{}
		group.Starts(command)
	}
	stdout := &limitedBuffer{limit: maximumCaptured}
	stderr := &limitedBuffer{limit: maximumCaptured}
	command.Stdout, command.Stderr = writerOr(invocation.Stdout, stdout), writerOr(invocation.Stderr, stderr)
	err := run(command, group)
	result := Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return result, &ExitError{
			Program: invocation.Program, Argument: first(invocation.Arguments), Code: exitError.ExitCode(), Stderr: string(result.Stderr),
			Signal: signalOf(exitError), CPU: cpuOf(exitError),
		}
	}
	if err != nil {
		return result, fmt.Errorf("run %s %s: %w", invocation.Program, first(invocation.Arguments), err)
	}
	return result, nil
}

// ExitCode is the exit status of a program that exited, or -1 for any other error.
func ExitCode(err error) int {
	var exitError *ExitError
	if errors.As(err, &exitError) {
		return exitError.Code
	}
	return -1
}

func writerOr(writer io.Writer, fallback *limitedBuffer) io.Writer {
	if writer != nil {
		return writer
	}
	return fallback
}

func first(arguments []string) string {
	if len(arguments) == 0 {
		return ""
	}
	return arguments[0]
}

// limitedBuffer keeps the first limit bytes written to it and drops the rest.
type limitedBuffer struct {
	bytes.Buffer
	limit int
}

func (b *limitedBuffer) Write(data []byte) (int, error) {
	if room := b.limit - b.Len(); room > 0 {
		b.Buffer.Write(data[:min(room, len(data))])
	}
	return len(data), nil
}

// run runs command, in its group when it has one.
func run(command *exec.Cmd, group *Group) error {
	if group == nil {
		return command.Run()
	}
	return RunInGroup(command, group)
}

// RunInGroup runs command and kills what is left of its group when the leader has exited: a
// child that outlived it is an orphan nobody else stops. The group gets that kill while the leader
// is an unreaped zombie, so its id cannot have been reused; after the reap no kill goes out. So
// the group is killed and drained on every way out, a cancel, an exit, a failed watch.
func RunInGroup(command *exec.Cmd, group *Group) error {
	if err := command.Start(); err != nil {
		return err
	}
	group.Started(command)
	watchError := group.AwaitExit()
	err := command.Wait()
	if watchError != nil {
		return fmt.Errorf("watch the exit of %s: %w", command.Path, watchError)
	}
	return err
}
