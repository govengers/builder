// Package git runs the git executable for the CLI: the snapshot (B67) and the push (B64) are
// plumbing commands of git itself, never a reimplementation.
package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Invocation is one run of git.
type Invocation struct {
	// Directory is the working directory of git.
	Directory string
	Arguments []string
	// Environment is git's whole environment, KEY=value. The caller builds it, usually with
	// Without, so git sees no variable the caller did not mean it to see.
	Environment []string
}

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
// *ExitError; a git that could not be started answers the start error.
func Run(ctx context.Context, invocation Invocation) ([]byte, error) {
	command := exec.CommandContext(ctx, "git", invocation.Arguments...) //nolint:gosec // G204: the executable is fixed; the arguments are built by this program
	command.Dir = invocation.Directory
	command.Env = invocation.Environment
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	err := command.Run()
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return nil, &ExitError{
			Arguments: invocation.Arguments,
			ExitCode:  exitError.ExitCode(),
			Stderr:    strings.TrimSpace(stderr.String()),
		}
	}
	if err != nil {
		return nil, fmt.Errorf("git %s: %w", strings.Join(invocation.Arguments, " "), err)
	}
	return stdout.Bytes(), nil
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
