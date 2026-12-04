package git_test

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// lockedBy takes flock how on path without waiting and answers whether it got it; it gives it
// back at once.
func lockedBy(t *testing.T, path string, how int) bool {
	t.Helper()
	file, err := os.OpenFile(path, os.O_RDWR, 0) //nolint:gosec // G304: the test's own repository
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	if err := syscall.Flock(int(file.Fd()), how|syscall.LOCK_NB); err != nil {
		require.ErrorIs(t, err, syscall.EWOULDBLOCK)
		return false
	}
	return true
}

// A hold keeps the repository's lock shared, so a collection cannot take it, and gives it back
// with its release (B117).
func TestAHoldKeepsTheLockShared(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	gate, lock := repositories.CollectionFiles(project)
	require.FileExists(t, gate, "created with the repository, for a reader through a read-only mount")

	ctx, release, err := repositories.Hold(t.Context(), project)
	require.NoError(t, err)
	require.False(t, lockedBy(t, lock, syscall.LOCK_EX), "a collection waits for the hold")
	require.True(t, lockedBy(t, lock, syscall.LOCK_SH), "another hold shares it")
	require.True(t, lockedBy(t, gate, syscall.LOCK_EX), "the gate is let go once the lock is held")
	again, releaseAgain, err := repositories.Hold(ctx, project)
	require.NoError(t, err)
	require.Equal(t, ctx, again, "the operation's own hold, never one inside another")
	releaseAgain()
	require.False(t, lockedBy(t, lock, syscall.LOCK_EX), "the inner release gave nothing back")

	_, _, err = repositories.Hold(ctx, uuid.Must(uuid.NewV7()))
	require.ErrorIs(t, err, git.ErrHeldElsewhere, "one hold at a time")
	release()
	// A process another test forked meanwhile holds a copy of the descriptor until it executes
	// its program, an instant.
	require.Eventually(t, func() bool { return lockedBy(t, lock, syscall.LOCK_EX) }, 5*time.Second, 10*time.Millisecond, "given back")
}

// A hold waits while a collection holds the gate, and its wait ends with its context (B117).
func TestAHoldWaitsAtAClosedGate(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	gatePath, _ := repositories.CollectionFiles(project)
	gate, err := os.OpenFile(gatePath, os.O_RDWR, 0) //nolint:gosec // G304: the test's own repository
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(gate.Fd()), syscall.LOCK_EX))

	waiting, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	_, _, err = repositories.Hold(waiting, project)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the gate is closed")

	held := make(chan error, 1)
	go func() {
		_, release, err := repositories.Hold(t.Context(), project)
		if err == nil {
			release()
		}
		held <- err
	}()
	require.NoError(t, gate.Close(), "the collection opens the gate")
	require.NoError(t, <-held)
}

// The git processes of a hold inherit its lock: one that outlives its call keeps the repository
// shared until it exits (B117, B75's rule).
func TestAGitProcessThatOutlivesItsCallKeepsTheHold(t *testing.T) {
	t.Parallel()
	started := filepath.Join(t.TempDir(), "started")
	program := filepath.Join(t.TempDir(), "git")
	// a git whose cat-file leaves a child behind that inherits every descriptor and lives 2 s
	script := "#!/bin/sh\nfor argument; do\n    if [ \"$argument\" = cat-file ]; then\n        (sleep 2) </dev/null >/dev/null 2>&1 &\n        touch " + started + "\n    fi\ndone\nexec git \"$@\"\n"
	require.NoError(t, os.WriteFile(program, []byte(script), 0o700)) //nolint:gosec // G306: the test executes it
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	_, lock := repositories.CollectionFiles(project)

	_, err = repositories.TreeOf(t.Context(), project, "4b825dc642cb6eb9a060e54bf8d69288fbee4904")
	require.ErrorIs(t, err, model.ErrCommitNotFound)
	require.FileExists(t, started)

	require.False(t, lockedBy(t, lock, syscall.LOCK_EX), "the child that outlived TreeOf holds it")
	require.Eventually(t, func() bool { return lockedBy(t, lock, syscall.LOCK_EX) }, 10*time.Second, 50*time.Millisecond,
		"given back when the child exits")
}
