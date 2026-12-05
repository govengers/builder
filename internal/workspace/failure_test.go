package workspace_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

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
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Git: wrapper})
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

// A panic while the tree is written stops and waits for git before it goes on: nothing of the
// preparation is left running.
func TestAPanicWhileWritingLeavesNoGitRunning(t *testing.T) { //nolint:paralleltest // goleak needs the package's other tests paused
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n", "b.txt": "b\n", "c.txt": "c\n"}, "")
	workspace.PanicBeforeWriting(t, "b.txt")

	panicked := func() (recovered any) {
		defer func() { recovered = recover() }()
		_ = newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit})
		return nil
	}()

	require.NotNil(t, panicked, "the panic goes on to the caller")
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
			workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: panickingRunner{program: program}})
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
