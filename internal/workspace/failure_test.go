package workspace_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/workspace"
)

// A preparation whose context ends while a blob streams ends at once: git is killed, its pipes
// close, and nothing waits on the other (review of W9a A1: a deadlock between os/exec's copy of
// cat-file's input and the session's read of its answers).
func TestAPreparationCancelledDuringABlobEndsAtOnce(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"big.bin": strings.Repeat("0123456789abcdef", 8<<20)}, "") // 128 MiB
	directory := filepath.Join(t.TempDir(), "workspace")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	prepared := make(chan error, 1)
	go func() {
		prepared <- newWorkspaces(t).Prepare(ctx, workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit})
	}()
	require.Eventually(t, func() bool {
		information, err := os.Stat(filepath.Join(directory, "big.bin"))
		return err == nil && information.Size() > 0
	}, 30*time.Second, time.Millisecond, "the blob streams")

	cancel()

	select {
	case err := <-prepared:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the preparation did not end after its context")
	}
}

// A cat-file cut off in the middle of a blob ends the preparation with an error, not a hang
// (review of W9a A1: with os/exec's copy of the session's pipes this hung).
func TestACatFileCutOffInABlobFailsThePreparation(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"big.bin": strings.Repeat("0123456789abcdef", 1<<20)}, "") // 16 MiB
	wrapper := filepath.Join(t.TempDir(), "git")
	script := "#!/bin/sh\ncase \" $* \" in *\" cat-file \"*) git \"$@\" | head -c 200000; exit 0;; esac\nexec git \"$@\"\n"
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700)) //nolint:gosec // G306: a test's executable
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Git: wrapper, MaximumEntries: testMaximumEntries})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		done <- workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit})
	}()

	select {
	case err := <-done:
		require.Error(t, err)
		require.NotErrorIs(t, err, workspace.ErrTree)
	case <-time.After(10 * time.Second):
		t.Fatal("the preparation hung on a cat-file cut off in a blob")
	}
}

// A panic while the tree is written stops and waits for every git process before it goes on: none
// is running and no pipe is left open the moment the caller recovers it.
func TestAPanicWhileWritingLeavesNoGitRunning(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	// A listing of about 300 KB: ls-tree is still writing, blocked on its pipe, when the panic
	// comes at the second entry.
	blob := source.gitInput("content\n", "hash-object", "-w", "--stdin")
	var listing strings.Builder
	for index := range 3000 {
		fmt.Fprintf(&listing, "100644 blob %s\tfile-with-a-name-of-some-length-%04d.txt\n", blob, index)
	}
	commit := source.git("commit-tree", source.gitInput(listing.String(), "mktree"), "-m", "wide")
	counting := &countingRunner{linger: "ls-tree"}
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: counting, MaximumEntries: testMaximumEntries})
	require.NoError(t, err)
	workspace.PanicBeforeWriting(workspaces, "file-with-a-name-of-some-length-0001.txt")

	panicked := recovered(func() {
		_ = workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit})
	})

	require.NotNil(t, panicked, "the panic goes on to the caller")
	require.Zero(t, counting.running.Load(), "no git process is running when the caller recovers")
	require.Zero(t, counting.openPipes(), "no pipe of a git process is left open")
}

// A panic in any of a preparation's goroutines is an error of the preparation, never a crash
// (CON-001).
func TestAPanicWhileGitRunsFailsThePreparation(t *testing.T) {
	t.Parallel()
	for _, program := range []string{"pack-objects", "index-pack", "cat-file", "update-index", "ls-tree"} {
		t.Run(program, func(t *testing.T) {
			t.Parallel()
			source := newSource(t, "sha1")
			commit := source.commit(map[string]string{"a.txt": "a\n"}, "")
			workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: panickingRunner{program: program}, MaximumEntries: testMaximumEntries})
			require.NoError(t, err)

			done := make(chan error, 1)
			go func() {
				done <- workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit})
			}()

			select {
			case err := <-done:
				require.ErrorContains(t, err, "panic")
			case <-time.After(10 * time.Second):
				t.Fatal("the preparation hung after a panic")
			}
		})
	}
}

// panickingRunner runs every program as process.Exec does but panics for the git command named.
type panickingRunner struct{ program string }

func (r panickingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, r.program) {
		panic("an injected panic in " + r.program)
	}
	return process.Exec{}.Run(ctx, invocation)
}

// recovered runs work and answers what it panicked with, nil for none.
func recovered(work func()) (value any) {
	defer func() { value = recover() }()
	work()
	return nil
}

// countingRunner runs every program as process.Exec does and counts those running, and the
// operating system pipes handed to them that are still open. The git command named by linger
// returns 200 ms after it ended, as a slow reaping might: a caller that does not wait for it then
// finds it still running, whatever the timing.
type countingRunner struct {
	running atomic.Int64
	linger  string
	mutex   sync.Mutex
	pipes   []*os.File
}

func (r *countingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	r.running.Add(1)
	defer r.running.Add(-1)
	if r.linger != "" && slices.Contains(invocation.Arguments, r.linger) {
		defer time.Sleep(200 * time.Millisecond)
	}
	r.mutex.Lock()
	for _, stream := range []any{invocation.Stdin, invocation.Stdout} {
		if file, isFile := stream.(*os.File); isFile {
			r.pipes = append(r.pipes, file)
		}
	}
	r.mutex.Unlock()
	return process.Exec{}.Run(ctx, invocation)
}

// openPipes counts the pipes handed to git whose descriptor this process still holds: a closed
// *os.File answers its Fd as invalid.
func (r *countingRunner) openPipes() int {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	open := 0
	for _, file := range r.pipes {
		if file.Fd() != ^uintptr(0) {
			open++
		}
	}
	return open
}
