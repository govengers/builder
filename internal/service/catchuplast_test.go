package service_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// Replays that use up every pass hold no run's proof back: one whose ref is here all along is
// proven, and so not lost after 10 minutes.
func TestReplaysThatUseUpThePassCostNoOtherRunItsProof(t *testing.T) {
	t.Parallel()
	kept, _, _ := twoDependent(t)
	kept.caller.Write("main.go", "package main // independent\n")
	healthy := kept.push(t, kept.snapshot(t, ""))
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	kept.replay(t, remote, healthy)
	options := &service.CatchUpOptions{PassBound: 2 * time.Second, ReplayBound: time.Second}
	options.Remote = replayHeld{Repositories: remote, clock: catchUpClock(t, options)}
	caughtUp, later := steppedCatchUp(t, kept, options)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.True(t, caughtUp.Assignable(healthy.ID, uuid.Nil))
	later()
	require.NoError(t, caughtUp.Lead(t.Context()))
	require.Equal(t, model.RunStateQueued, kept.run(t, healthy.ID).State)
}

// A run that waited when the period began and that this leader's own intake took on since is
// proven, however old the catch-up is.
func TestARunTheIntakeTookOnIsNotLostAfterTheBound(t *testing.T) {
	t.Parallel()
	for name, held := range map[string]bool{"before the bound": false, "after it": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			takenOnByTheIntake(t, held)
		})
	}
}

// takenOnByTheIntake has the intake hold a waiting run while the catch-up looks, past the bound
// too where held, and then take it on.
func takenOnByTheIntake(t *testing.T, held bool) {
	t.Helper()
	kept, run := waitingKept(t)
	intake := kept.application.Execution.Intake
	release, admitted := intake.TryAdmit(run.ID)
	require.True(t, admitted)
	caughtUp, later := steppedCatchUp(t, kept, &service.CatchUpOptions{Remote: kept.application.Execution.Remote, Admit: intake.TryAdmit})
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	if held {
		later()
		require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp, "that push decides")
	}
	release()
	taken, err := intake.Reconcile(t.Context(), *run)
	require.NoError(t, err)
	require.True(t, taken.Queued())
	if !held {
		later()
	}

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
}

// refsHeld is a repository whose look at one run's pushed refs hangs while held.
type refsHeld struct {
	*git.Repositories
	clock *stepClock
	held  atomic.Bool
}

func (r *refsHeld) PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error) {
	if r.held.Load() {
		return model.PushedRefs{}, r.clock.hang(ctx)
	}
	return r.Repositories.PushedRefs(ctx, project, run)
}

// The last look has a bound of its own, and a run whose refs cannot be read is not ended.
func TestAHangingLastLookEndsWithItsBound(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	kept.loseRepository(t)
	remote := &refsHeld{Repositories: kept.application.Execution.Remote}
	record := &tableRecord{RunRepository: kept.record, away: kept.pack(t, run.ID).ReceiveID}
	var passed atomic.Int64
	options := &service.CatchUpOptions{
		Record: record, RunService: kept.application.Runs,
		Now: func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
	}
	remote.clock = catchUpClock(t, options)
	options.Remote = remote
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	passed.Store(int64(11 * time.Minute))
	remote.held.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	left := caughtUp.Lead(ctx)

	require.NoError(t, ctx.Err(), "the last look does not end with its bound")
	require.ErrorIs(t, left, model.ErrCatchingUp)
	require.Equal(t, model.RunStateWaiting, kept.run(t, run.ID).State)
}

// A base commit is written for the replay that leans on it, from the ref of its tree, and no
// other: no ref holds it, so it need not be here before.
func TestAReplayWritesTheBaseCommitItLeansOnAndNoOther(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	remote := kept.application.Execution.Remote
	repository := remote.Path(kept.project)
	kept.caller.Write("main.go", "package main // of no push that leans\n")
	other := kept.push(t, kept.snapshot(t, ""))
	leanedOn, err := git.BaseCommitID(first.Tree)
	require.NoError(t, err)
	unused, err := git.BaseCommitID(other.Tree)
	require.NoError(t, err)
	// The server has the first run's push and not the second's, and neither base commit.
	for _, ref := range []string{"refs/bases/" + first.ID.String(), "refs/bases/" + other.ID.String(), "refs/accepted/" + second.ID.String()} {
		kept.caller.Git("-C", repository, "update-ref", "-d", ref)
	}
	for _, base := range []string{leanedOn, unused} {
		require.NoError(t, os.Remove(filepath.Join(repository, "objects", base[:2], base[2:])))
	}
	there := func(commit string) bool {
		_, err := remote.TreeOf(t.Context(), kept.project, commit)
		return err == nil
	}
	require.False(t, there(leanedOn))
	caughtUp := kept.catchUp(t, nil)
	// The open runs' own bases are written when they are proven: ended, nothing but a replay asks.
	for _, run := range []uuid.UUID{first.ID, second.ID, other.ID} {
		_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run}, nil)
		require.NoError(t, err)
	}

	require.NoError(t, caughtUp.Lead(t.Context()))

	kept.holds(t, second)
	require.True(t, there(leanedOn))
	require.False(t, there(unused))
}

// basesStuck is a repository whose first writing of a base commit never ends.
type basesStuck struct {
	*git.Repositories
	clock *stepClock
	after atomic.Bool
}

func (r *basesStuck) EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error {
	if !r.after.Swap(true) {
		return r.clock.hang(ctx)
	}
	return r.Repositories.EnsureBaseCommits(ctx, project, trees)
}

// A write of a base commit that never ends costs the bound of its step and says nothing of any run:
// the next pass writes it.
func TestAHangingBaseCommitLosesNoRun(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	kept.loseRepository(t)
	options := &service.CatchUpOptions{Record: kept.record, RunService: kept.application.Runs}
	remote := &basesStuck{Repositories: kept.application.Execution.Remote, clock: catchUpClock(t, options)}
	options.Remote = remote
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, 30*time.Second, remote.clock.at(), "the proof that hung took its bound, the others none")
	for _, run := range []*model.Run{first, second} {
		require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
		require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
	}
}

// A listing of more than 4 MiB of refs is read to its end. The catch-up's and housekeeping's list
// the same refs with lines of different lengths, so each has as many as its own listing needs.
func TestAListingBeyondTheCapturedBoundLosesNoRef(t *testing.T) {
	t.Parallel()
	// The pin of an ended run, listed behind the accepted refs, still gives the run that leans on it
	// its base.
	t.Run("the catch-up", func(t *testing.T) {
		t.Parallel()
		kept, first, second := twoDependent(t)
		_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: first.ID}, nil)
		require.NoError(t, err)
		_, err = kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
		require.NoError(t, err)
		kept.requireNoPack(t, first.ID)
		kept.loseRepository(t)
		path := kept.application.Execution.Remote.Path(kept.project)
		require.NoError(t, kept.application.Execution.Remote.Ensure(t.Context(), kept.project))
		kept.caller.Git("push", "--quiet", path, first.Commit+":refs/pins/"+first.ID.String())
		kept.manyRefs(t, 35000)
		listed := kept.caller.Git("-C", path, "for-each-ref", "--format=%(refname) %(objectname) %(tree)", "refs/accepted/")
		require.Greater(t, len(listed), 4<<20, "the pin comes after it")

		require.NoError(t, kept.catchUp(t, nil).Lead(t.Context()))

		require.Equal(t, model.RunStateQueued, kept.run(t, second.ID).State)
	})
	t.Run("housekeeping", func(t *testing.T) {
		t.Parallel()
		kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
		require.NoError(t, kept.application.Execution.Remote.Ensure(t.Context(), kept.project))
		kept.manyRefs(t, 85000)
		path := kept.application.Execution.Remote.Path(kept.project)
		require.Greater(t, len(kept.caller.Git("-C", path, "for-each-ref", "--format=%(refname)", "refs/accepted/")), 4<<20)

		runs, err := kept.application.Execution.Remote.RunRefs(t.Context(), kept.project)

		require.NoError(t, err)
		require.Len(t, runs, 85000)
	})
}

// manyRefs writes count accepted refs of runs nobody knows into the project's repository, which
// holds the commit they name.
func (k *keeping) manyRefs(t *testing.T, count int) {
	t.Helper()
	path := k.application.Execution.Remote.Path(k.project)
	k.caller.Write("main.go", "package main // independent\n")
	other := k.snapshot(t, "")
	k.caller.Git("push", "--quiet", path, other+":refs/heads/seed")
	var refs strings.Builder
	for number := range count {
		fmt.Fprintf(&refs, "%s refs/accepted/01912345-1234-7000-8000-%012x\n", other, number)
	}
	require.NoError(t, os.WriteFile(path+"/packed-refs", []byte(refs.String()), 0o600))
}

// A list of missing objects beyond 4 MiB is read to its end: the object named after it keeps the
// tree from counting as whole.
func TestAMissingObjectBeyondTheCapturedBoundIsFound(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	remote := kept.application.Execution.Remote
	path := remote.Path(kept.project)
	var batch strings.Builder
	batch.WriteString("commit refs/heads/input\ncommitter builder <test@example.com> 1000000000 +0000\ndata 3\nabc\n")
	for number := range 9400 {
		fmt.Fprintf(&batch, "M 100644 inline %s/%s%d\ndata 5\n%05d\n", strings.Repeat("a", 230), strings.Repeat("b", 230), number, number)
	}
	batch.WriteString("\ndone\n")
	kept.caller.GitInput(batch.String(), "-C", path, "fast-import", "--quiet")
	subtree := kept.caller.Git("-C", path, "rev-parse", "input:"+strings.Repeat("a", 230))
	missing := kept.caller.GitInput("final blob", "-C", path, "hash-object", "-w", "--stdin")
	tree := kept.caller.GitInput("040000 tree "+subtree+"\t"+strings.Repeat("a", 230)+"\n100644 blob "+missing+"\tz\n", "-C", path, "mktree")
	commit := kept.caller.Git("-C", path, "commit-tree", "-m", "test", tree)
	kept.caller.Git("-C", path, "update-ref", "-d", "refs/heads/input")
	require.NoError(t, os.Remove(path+"/objects/"+missing[:2]+"/"+missing[2:]))
	listed := kept.caller.Git("-C", path, "rev-list", "--objects", "--missing=print", commit, "--not", "--all")
	require.Greater(t, strings.Index(listed, "?"+missing), 4<<20)

	require.ErrorIs(t, remote.Whole(t.Context(), kept.project, commit), model.ErrNotFound)
}

// A leadership that ends between the last look and the ending write ends the write, not the run.
func TestALeadershipThatEndsAtTheEndingWriteEndsNoRun(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	configuration := kept.application.Pool.Config().Copy()
	var armed atomic.Bool
	var writes atomic.Int32
	var caughtUp *service.CatchUp
	configuration.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) {
		if armed.Load() && bytes.Contains(debug.Stack(), []byte("(*RunService).LoseFiles(")) {
			writes.Add(1)
			caughtUp.Forget()
		}
		return true, nil
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: pool, Auditor: kept.application.Audit})
	require.NoError(t, err)
	runService, err := service.NewRunService(&service.RunServiceOptions{RunRepository: runs, Pins: remote, Trees: remote, TreeBounds: model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1000000}})
	require.NoError(t, err)
	caughtUp, err = service.NewCatchUp(&service.CatchUpOptions{
		Remote: remote, RunService: runService, Record: withoutPushes{kept.record},
		Sources: []func(context.Context, uuid.UUID) error{func(context.Context, uuid.UUID) error { armed.Store(true); return nil }},
	})
	require.NoError(t, err)

	require.Error(t, caughtUp.Lead(t.Context()))

	require.Positive(t, writes.Load())
	require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
}
