package service_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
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
	held atomic.Bool
}

func (r *refsHeld) PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error) {
	if r.held.Load() {
		<-ctx.Done()
		return model.PushedRefs{}, ctx.Err()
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
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Remote: remote, Record: record, RunService: kept.application.Runs, PassBound: 4 * time.Second, ReplayBound: 2 * time.Second, ProofBound: time.Second,
		Now: func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
	})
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

// basesOnce is a repository that notes the most often it was asked for one tree's base in one call.
type basesOnce struct {
	*git.Repositories
	most atomic.Int64
}

func (r *basesOnce) EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error {
	times := map[string]int64{}
	for _, tree := range trees {
		times[tree]++
		r.most.Store(max(r.most.Load(), times[tree]))
	}
	return r.Repositories.EnsureBaseCommits(ctx, project, trees)
}

// The refs of many runs on one tree are one base commit to write: each time it is asked for while
// the repository lacks it is a git process of its own, out of the pass's bound.
func TestACatchUpAsksForTheBaseOfATreeOnce(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	remote := kept.application.Execution.Remote
	push := []string{"push", "--quiet", remote.Path(kept.project)}
	var trees []string
	for content := range 2 {
		kept.caller.Write("main.go", fmt.Sprintf("package main // %d\n", content))
		commit := kept.snapshot(t, "")
		trees = append(trees, kept.push(t, commit).Tree)
		for number := range 8 { // so many that the trees never come sorted by chance
			push = append(push, fmt.Sprintf("%s:refs/accepted/01912345-1234-7000-800%d-%012x", commit, content, number))
		}
	}
	kept.loseRepository(t)
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	kept.caller.Git(push...)
	bases := &basesOnce{Repositories: remote}
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{Record: kept.record, Remote: bases, RunService: kept.application.Runs})
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, int64(1), bases.most.Load())
	for _, tree := range trees {
		base, err := git.BaseCommitID(tree)
		require.NoError(t, err)
		kept.caller.Git("-C", remote.Path(kept.project), "cat-file", "-e", base)
	}
}

// basesStuck is a repository whose first writing of the base commits never ends.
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

// A pass that is over before its base commits are written replays nothing and says nothing of any
// run: the next one does both.
func TestAPassCutAtItsBaseCommitsLosesNoRun(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	kept.loseRepository(t)
	options := &service.CatchUpOptions{Record: kept.record, RunService: kept.application.Runs}
	remote := &basesStuck{Repositories: kept.application.Execution.Remote, clock: catchUpClock(t, options)}
	options.Remote = remote
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, 2*time.Minute, remote.clock.at(), "the first pass took its bound, the others none")
	for _, run := range []*model.Run{first, second} {
		require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
		require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
	}
}

// A listing of more than 4 MiB of refs is read to its end: the pin of an ended run among them
// still gives the run that leans on it its base.
func TestAListingBeyondTheCapturedBoundLosesNoRef(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: first.ID}, nil)
	require.NoError(t, err)
	_, err = kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	kept.requireNoPack(t, first.ID)
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	path := remote.Path(kept.project)
	kept.caller.Git("push", "--quiet", path, first.Commit+":refs/pins/"+first.ID.String())
	kept.caller.Write("main.go", "package main // independent\n")
	other := kept.snapshot(t, "")
	kept.caller.Git("push", "--quiet", path, other+":refs/heads/seed")
	var refs strings.Builder
	for number := range 85000 {
		fmt.Fprintf(&refs, "%s refs/accepted/01912345-1234-7000-8000-%012x\n", other, number)
	}
	require.NoError(t, os.WriteFile(path+"/packed-refs", []byte(refs.String()), 0o600))

	require.NoError(t, kept.catchUp(t, nil).Lead(t.Context()))

	require.Equal(t, model.RunStateQueued, kept.run(t, second.ID).State)
	// Housekeeping reads the same listing.
	runs, err := remote.RunRefs(t.Context(), kept.project)
	require.NoError(t, err)
	require.Greater(t, len(runs), 85000)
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
