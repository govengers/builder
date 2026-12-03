// Package git runs the git executable for the CLI: the snapshot (B67) and the push (B64) are
// plumbing commands of git itself, never a reimplementation.
package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"time"
)

// Invocation is one run of git.
type Invocation struct {
	// Directory is the working directory of git.
	Directory string
	Arguments []string
	// Environment is git's whole environment, KEY=value. The caller builds it, usually with
	// Without, so git sees no variable the caller did not mean it to see.
	Environment []string
	// Stdin is git's standard input; nil is none.
	Stdin io.Reader
	// MaximumOutputBytes bounds git's standard output and standard error each; crossing it kills
	// git and fails the run. Zero leaves standard output unbounded and standard error at 1 MiB.
	MaximumOutputBytes int
}

// waitDelay bounds how long Run waits for git's output after ctx ended and the process group
// was killed: a helper that escaped the group cannot keep Run waiting for ever.
const waitDelay = 5 * time.Second

// ExitError is a git command that ran and failed. Stderr is what git wrote to standard error,
// trimmed.
type ExitError struct {
	Arguments []string
	ExitCode  int
	Stderr    string
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("git %s: exit status %d: %s", strings.Join(e.Arguments, " "), e.ExitCode, e.Stderr)
}

// Run runs git and answers its standard output. A git that exits non-zero answers an
// *ExitError; a git that could not be started answers the start error. When ctx ends, git and
// every process it started (remote helpers, credential helpers) are killed as one group.
func Run(ctx context.Context, invocation Invocation) ([]byte, error) {
	command := exec.CommandContext(ctx, "git", invocation.Arguments...) //nolint:gosec // G204: the executable is fixed; the arguments are built by this program
	command.Dir = invocation.Directory
	command.Env = invocation.Environment
	command.Stdin = invocation.Stdin
	command.WaitDelay = waitDelay
	group := &processGroup{}
	group.startsGroup(command)
	stderrLimit := defaultStderrLimit
	if invocation.MaximumOutputBytes > 0 {
		stderrLimit = invocation.MaximumOutputBytes
	}
	// The bounds kill the group themselves, not through ctx: once git has exited, os/exec stops
	// watching ctx while a helper may still be writing.
	stdout := &cappedBuffer{limit: invocation.MaximumOutputBytes, exceed: group.kill}
	stderr := &cappedBuffer{limit: stderrLimit, exceed: group.kill}
	command.Stdout = stdout
	command.Stderr = stderr
	err := runInGroup(command, group)
	if stdout.exceeded || stderr.exceeded {
		return nil, fmt.Errorf("git %s: more than %d bytes of output", strings.Join(invocation.Arguments, " "), max(stdout.limit, stderr.limit))
	}
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return nil, &ExitError{
			Arguments: invocation.Arguments,
			ExitCode:  exitError.ExitCode(),
			Stderr:    strings.TrimSpace(stderr.buffer.String()),
		}
	}
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", strings.Join(invocation.Arguments, " "), err)
	}
	return stdout.buffer.Bytes(), nil
}

// runInGroup runs command and kills what is left of its group when git has exited: a helper
// that outlived git is an orphan nobody else stops. The group is killed while git is a zombie,
// not yet reaped, so the group's id cannot have been reused by then.
func runInGroup(command *exec.Cmd, group *processGroup) error {
	if err := command.Start(); err != nil {
		return err
	}
	group.started(command)
	killedAtExit := group.killWhenLeaderExits()
	err := command.Wait()
	if !killedAtExit {
		group.lastKill() // without an unreaped wait on this system: the best that is left
	}
	return err
}

// defaultStderrLimit bounds git's standard error when the invocation names no bound: a server's
// messages reach it ("remote: ..."), so it is never unbounded.
const defaultStderrLimit = 1 << 20

// cappedBuffer keeps git's output up to limit bytes (no limit when zero). Crossing the limit
// calls exceed, which kills git and its helpers at once, and drops the rest. Its two buffers
// are written by two goroutines of os/exec, each its own; exceed is safe for concurrent use.
type cappedBuffer struct {
	buffer   bytes.Buffer
	limit    int
	exceed   func()
	exceeded bool
}

func (c *cappedBuffer) Write(data []byte) (int, error) {
	if c.exceeded {
		return len(data), nil
	}
	if c.limit > 0 && c.buffer.Len()+len(data) > c.limit {
		c.exceeded = true
		c.exceed()
		return len(data), nil
	}
	return c.buffer.Write(data)
}

// Without answers environment without the variables whose name drop selects.
func Without(environment []string, drop func(name string) bool) []string {
	kept := make([]string, 0, len(environment))
	for _, variable := range environment {
		name, _, _ := strings.Cut(variable, "=")
		if !drop(name) {
			kept = append(kept, variable)
		}
	}
	return kept
}

// WithoutRepositoryOverrides answers environment without the variables that point git at
// another repository, work tree, index or object database than its working directory names.
// A git hook, for example, runs with them set.
func WithoutRepositoryOverrides(environment []string) []string {
	return Without(environment, func(name string) bool {
		switch name {
		case "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_PREFIX", "GIT_COMMON_DIR",
			"GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE":
			return true
		default:
			return false
		}
	})
}
