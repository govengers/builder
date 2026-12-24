// Package process runs the programs builder drives, git and the container runtime's CLI,
// behind one small seam: the clients take a Runner, main gives them Exec, and their tests give
// them a fake that answers what the program would.
package process

import (
	"bytes"
	"cmp"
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
	// Interrupt ends the program with SIGTERM when ctx ends, SIGKILL only after WaitDelay: a
	// program in a transaction of files (git's ref transactions) removes its lock files on
	// SIGTERM and leaves them on SIGKILL. Not with OwnGroup.
	Interrupt bool
	// StderrBound is how many bytes of a captured standard error are kept; 0 keeps the general
	// bound (4 MiB). A mirror's git processes keep 64 KiB (B111): their text carries the origin's.
	StderrBound int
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
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("%s %s: exit status %d: %s", e.Program, e.Argument, e.Code, stderrExcerpt(e.Stderr))
}

// errorExcerptBytes bounds the standard error an ExitError's text carries: its end, where a
// program says why it failed. The whole capture stays in Stderr for whoever classifies it.
const errorExcerptBytes = 1024

// stderrExcerpt is the end of a program's standard error, at most errorExcerptBytes, cut at a
// line's start when one is near.
func stderrExcerpt(stderr string) string {
	stderr = strings.TrimSpace(stderr)
	if len(stderr) <= errorExcerptBytes {
		return stderr
	}
	tail := stderr[len(stderr)-errorExcerptBytes:]
	if line := strings.IndexByte(tail, '\n'); line >= 0 && line < errorExcerptBytes/2 {
		tail = tail[line+1:]
	}
	return fmt.Sprintf("[%d bytes before] %s", len(stderr)-len(tail), strings.ToValidUTF8(tail, ""))
}

// Runner runs a program to its end. It answers an *ExitError for a non-zero exit status, ctx's
// error when ctx ended the program, and any other error when the program did not run.
type Runner interface {
	Run(ctx context.Context, invocation Invocation) (Result, error)
}

// ErrOutputCut is a program that succeeded and printed more on its standard output than is
// captured: what was kept is not its answer.
var ErrOutputCut = errors.New("process: the standard output was longer than the captured bound")

// The bounds of a captured output: a program that prints more is cut, never buffered without
// a limit, and an answer that was cut is an error.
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
	if invocation.Interrupt {
		command.Cancel = func() error { return interrupt(command.Process) }
	}
	var group *Group
	if invocation.OwnGroup {
		group = &Group{}
		group.Starts(command)
	}
	stdout := &limitedBuffer{limit: maximumCaptured}
	stderr := &limitedBuffer{limit: cmp.Or(invocation.StderrBound, maximumCaptured), keepTail: true}
	command.Stdout, command.Stderr = writerOr(invocation.Stdout, stdout), writerOr(invocation.Stderr, stderr)
	err := run(command, group)
	result := Result{Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return result, &ExitError{Program: invocation.Program, Argument: first(invocation.Arguments), Code: exitError.ExitCode(), Stderr: string(result.Stderr)}
	}
	if err != nil {
		return result, fmt.Errorf("run %s %s: %w", invocation.Program, first(invocation.Arguments), err)
	}
	if invocation.Stdout == nil && stdout.cut {
		return result, fmt.Errorf("run %s %s: %w", invocation.Program, first(invocation.Arguments), ErrOutputCut)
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

// limitedBuffer keeps at most limit bytes of what is written to it: the first ones, or with
// keepTail the first and the last half each, with a line between them that says how much was cut
// (a program's standard error: its own last words come after whatever it relayed, B111). The
// buffer is a field, not embedded: an embedded bytes.Buffer's ReadFrom would be promoted, and
// os/exec's io.Copy of a child's output would call it, never the bounded Write.
type limitedBuffer struct {
	buffer   bytes.Buffer
	limit    int
	keepTail bool
	cut      bool   // something was dropped, without keepTail
	tail     []byte // the last bytes past the head, at most twice the tail's half while written
	past     int    // how many bytes came past the head
}

func (b *limitedBuffer) Write(data []byte) (int, error) {
	written := len(data)
	head := b.limit
	if b.keepTail {
		head = b.limit / 2
	}
	if room := head - b.buffer.Len(); room > 0 {
		taken := min(room, len(data))
		b.buffer.Write(data[:taken])
		data = data[taken:]
	}
	b.cut = b.cut || !b.keepTail && len(data) > 0
	if !b.keepTail || len(data) == 0 {
		return written, nil
	}
	b.past += len(data)
	half := b.limit - head
	b.tail = append(b.tail, data...)
	if len(b.tail) > 2*half {
		b.tail = append(b.tail[:0], b.tail[len(b.tail)-half:]...)
	}
	return written, nil
}

// Bytes is what the buffer kept.
func (b *limitedBuffer) Bytes() []byte {
	half := b.limit - b.limit/2
	if !b.keepTail || b.past <= half {
		return append(b.buffer.Bytes(), b.tail...)
	}
	kept := bytes.Clone(b.buffer.Bytes())
	kept = fmt.Appendf(kept, "\n[%d bytes cut]\n", b.past-half)
	return append(kept, b.tail[len(b.tail)-half:]...)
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
