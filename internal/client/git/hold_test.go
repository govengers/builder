package git_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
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

	ctx, release, err := repositories.Hold(t.Context(), project, model.HoldIntake)
	require.NoError(t, err)
	require.False(t, lockedBy(t, lock, syscall.LOCK_EX), "a collection waits for the hold")
	require.True(t, lockedBy(t, lock, syscall.LOCK_SH), "another hold shares it")
	require.True(t, lockedBy(t, gate, syscall.LOCK_EX), "the gate is let go once the lock is held")
	again, releaseAgain, err := repositories.Hold(ctx, project, model.HoldIntake)
	require.NoError(t, err)
	require.Equal(t, ctx, again, "the operation's own hold, never one inside another")
	releaseAgain()
	require.False(t, lockedBy(t, lock, syscall.LOCK_EX), "the inner release gave nothing back")

	_, _, err = repositories.Hold(ctx, uuid.Must(uuid.NewV7()), model.HoldIntake)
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
	_, _, err = repositories.Hold(waiting, project, model.HoldIntake)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the gate is closed")
	_, _, err = repositories.TryHold(t.Context(), project, model.HoldIntake)
	require.ErrorIs(t, err, model.ErrObjectsCollected, "TryHold does not wait")

	held := make(chan error, 1)
	go func() {
		_, release, err := repositories.Hold(t.Context(), project, model.HoldIntake)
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

// closeGate holds the project's gate exclusive, as a collection's window does, until the test
// ends or the returned function opens it.
func closeGate(t *testing.T, repositories *git.Repositories, project uuid.UUID) func() {
	t.Helper()
	gatePath, _ := repositories.CollectionFiles(project)
	gate, err := os.OpenFile(gatePath, os.O_RDWR, 0) //nolint:gosec // G304: the test's own repository
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(gate.Fd()), syscall.LOCK_EX))
	opened := false
	open := func() {
		if !opened {
			opened = true
			require.NoError(t, gate.Close())
		}
	}
	t.Cleanup(open)
	return open
}

// Every method that reads objects or writes objects or refs holds the repository's objects: with
// the gate closed by a window, each waits and ends with its context (B117).
func TestEveryObjectMethodWaitsForAWindow(t *testing.T) {
	t.Parallel()
	served := newRemote(t)
	caller := newCheckout(t)
	caller.write("a", "a")
	tree := caller.tree()
	commit := caller.commit(tree)
	output, err := caller.push(served.url(), commit+":refs/runs/"+served.run.String())
	require.NoError(t, err, output)
	repositories, project, run := served.repositories, served.project, served.run
	snapshot := model.Snapshot{Commit: commit, Tree: tree}
	bounds := model.TreeBounds{MaximumFiles: 10, MaximumBytes: 1 << 20}
	closeGate(t, repositories, project)
	methods := map[string]func(ctx context.Context) error{
		"Receive": func(ctx context.Context) error {
			return repositories.Receive(ctx, project, run, strings.NewReader(""), io.Discard)
		},
		"Accept":   func(ctx context.Context) error { return repositories.Accept(ctx, project, run, snapshot, true) },
		"Pin":      func(ctx context.Context) error { return repositories.Pin(ctx, project, run, commit) },
		"Snapshot": func(ctx context.Context) error { _, err := repositories.Snapshot(ctx, project, run); return err },
		"TreeOf":   func(ctx context.Context) error { _, err := repositories.TreeOf(ctx, project, commit); return err },
		"SnapshotCommit": func(ctx context.Context) error {
			_, err := repositories.SnapshotCommit(ctx, project, tree)
			return err
		},
		"Checkout": func(ctx context.Context) error {
			_, err := repositories.Checkout(ctx, project, commit, filepath.Join(t.TempDir(), "workspace"))
			return err
		},
		"ParentTree": func(ctx context.Context) error { _, err := repositories.ParentTree(ctx, project, commit); return err },
		"Walk":       func(ctx context.Context) error { _, err := repositories.Walk(ctx, project, tree, bounds); return err },
		"Difference": func(ctx context.Context) error {
			_, err := repositories.Difference(ctx, project, tree, tree, bounds)
			return err
		},
	}
	for name, method := range methods {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		err := method(ctx)
		cancel()
		require.ErrorIs(t, err, context.DeadlineExceeded, "%s waits for the window", name)
	}
}

// A hold asked for with a context that ended already is refused, even when no one holds the
// repository (B117: each attempt checks its context).
func TestAHoldWithAnEndedContextIsRefused(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := repositories.Hold(ended, project, model.HoldIntake)
	require.ErrorIs(t, err, context.Canceled)
}

// A retirement holds the objects for its ref transaction (B117), and only for that: with nothing
// to retire it writes nothing and takes no hold.
func TestARetirementWaitsForAWindow(t *testing.T) {
	t.Parallel()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20, MaximumBaseRefs: 1})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("a", "a")
	commit := caller.commit(caller.tree())
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/bases/"+uuid.Must(uuid.NewV7()).String())
	open := closeGate(t, repositories, project)
	require.NoError(t, repositories.RetireBases(t.Context(), project, noOpenRuns), "one base: nothing to retire, no hold")

	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/bases/"+uuid.Must(uuid.NewV7()).String())
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, repositories.RetireBases(ctx, project, noOpenRuns), context.DeadlineExceeded, "two bases: it waits for the window")
	open()
	require.NoError(t, repositories.RetireBases(t.Context(), project, noOpenRuns))
}

// A push's hold waits only its bound: a window that keeps the gate closed past it refuses the
// hold as collected, the push's own context left whole, and the metrics count the refusal by
// kind; once the gate opens the hold is taken (B117).
func TestAHoldWithinABoundIsRefusedAsCollected(t *testing.T) {
	t.Parallel()
	registry := prometheus.NewRegistry()
	metrics, err := git.NewHoldMetrics(registry, "builder")
	require.NoError(t, err)
	repositories, err := git.New(&git.Options{
		Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20, HoldMetrics: metrics,
	})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	open := closeGate(t, repositories, project)

	began := time.Now()
	_, _, err = repositories.HoldWithin(t.Context(), project, model.HoldPush, 200*time.Millisecond)
	require.ErrorIs(t, err, model.ErrObjectsCollected)
	require.Less(t, time.Since(began), 5*time.Second, "it waits its bound, not its context")
	require.NoError(t, t.Context().Err())
	require.InDelta(t, 1, metricOf(t, registry, "builder_git_hold_failures_total", model.HoldPush).GetCounter().GetValue(), 0)
	require.InDelta(t, 0, metricOf(t, registry, "builder_git_hold_failures_total", model.HoldIntake).GetCounter().GetValue(), 0)

	_, _, err = repositories.TryHold(t.Context(), project, model.HoldIntake)
	require.ErrorIs(t, err, model.ErrObjectsCollected)
	require.InDelta(t, 0, metricOf(t, registry, "builder_git_hold_failures_total", model.HoldIntake).GetCounter().GetValue(), 0,
		"a hold that does not wait gives way and waits after: no failure")
	ending, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	_, _, err = repositories.Hold(ending, project, model.HoldIntake)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.InDelta(t, 1, metricOf(t, registry, "builder_git_hold_failures_total", model.HoldIntake).GetCounter().GetValue(), 0,
		"a waiting hold whose budget ended at the closed gate: a window kept it out")

	open()
	held, release, err := repositories.HoldWithin(t.Context(), project, model.HoldPush, 200*time.Millisecond)
	require.NoError(t, err)
	require.NotNil(t, held)
	release()
	require.Equal(t, uint64(2), metricOf(t, registry, "builder_git_hold_wait_seconds", model.HoldPush).GetHistogram().GetSampleCount(),
		"every hold's wait is measured")
}

// metricOf finds the metric of name with the label kind in registry.
func metricOf(t *testing.T, registry *prometheus.Registry, name string, kind model.HoldKind) *dto.Metric {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metric.GetLabel()[0].GetValue() == string(kind) {
				return metric
			}
		}
	}
	require.Failf(t, "no metric", "%s{kind=%s}", name, kind)
	return nil
}
