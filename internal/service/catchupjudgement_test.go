package service_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// runningKept is a kept push whose run is running.
func runningKept(t *testing.T) (*keeping, *model.Run) {
	t.Helper()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	running, err := kept.application.Runs.Start(t.Context(), run.ID, model.Start{
		ImageDigest: testapplication.DigestOf(sandboxImage), Tree: run.Tree, WorkspaceCommit: run.Commit, ExecutionPolicy: kept.application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	return kept, running
}

// A run that ends as lost may still have its assignment out: it stays held until Forget.
func TestAnEndedRunIsNeverReleased(t *testing.T) {
	t.Parallel()
	kept, running := runningKept(t)
	_, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	kept.loseRepository(t)
	caughtUp := kept.catchUp(t, nil)
	sent := service.WithheldAssignment(t, *running, caughtUp)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.SummaryFilesLost, kept.run(t, running.ID).Summary)
	assert.False(t, caughtUp.Assignable(running.ID, uuid.Nil))
	assert.False(t, caughtUp.Assignable(uuid.New(), running.ID), "nor a part of it")
	assert.True(t, caughtUp.CaughtUp())
	require.Empty(t, sent())
}

// failingBases is a repository that cannot write the commit a run's tree rests on.
type failingBases struct{ *git.Repositories }

func (failingBases) EnsureBaseCommits(context.Context, uuid.UUID, []string) error {
	return errors.New("no space left on the volume")
}

// The last proof pins the commit and then fails: the refs are read once more, and a run whose ref
// names its commit is never lost.
func TestARunIsNotLostWhoseRefNamesItsCommitWhateverFailed(t *testing.T) {
	t.Parallel()
	kept, running := runningKept(t)
	_, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	caughtUp, later := steppedCatchUp(t, kept, &service.CatchUpOptions{
		Remote:  failingBases{remote},
		Sources: []func(context.Context, uuid.UUID) error{func(context.Context, uuid.UUID) error { return errors.New("the source is away") }},
	})
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), running.Commit+":refs/heads/another")
	later()

	_ = caughtUp.Lead(t.Context())

	refs, err := remote.RunCommits(t.Context(), kept.project)
	require.NoError(t, err)
	require.Equal(t, running.Commit, refs[running.ID].Pinned.Commit)
	require.Equal(t, model.RunStateRunning, kept.run(t, running.ID).State)
}

// A waiting run whose push cannot be read is handed its commit once another run has brought it.
func TestAWaitingRunGetsTheCommitAnotherRunBrought(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	remote := kept.application.Execution.Remote
	pack := kept.pack(t, run.ID)
	kept.loseRepository(t)
	record := &tableRecord{RunRepository: kept.record, away: pack.ReceiveID}
	var passed atomic.Int64
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: record, Remote: remote, RunService: kept.application.Runs, Admit: kept.application.Execution.Intake.TryAdmit,
		Now: func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), pack.Tip+":refs/accepted/"+uuid.NewString())
	passed.Store(int64(11 * time.Minute))

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.NotEqual(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
	refs, err := remote.PushedRefs(t.Context(), kept.project, run.ID)
	require.NoError(t, err)
	require.Equal(t, pack.Tip, refs.Accepted)
}

// countedStall is a repository whose look at one run's pushed refs hangs while held, and counts.
type countedStall struct {
	*git.Repositories
	stalled uuid.UUID
	held    atomic.Bool
	looks   atomic.Int32
}

func (r *countedStall) PushedRefs(ctx context.Context, project, run uuid.UUID) (model.PushedRefs, error) {
	if r.held.Load() && run == r.stalled {
		r.looks.Add(1)
		<-ctx.Done()
		return model.PushedRefs{}, ctx.Err()
	}
	return r.Repositories.PushedRefs(ctx, project, run)
}

// A try judges a run once, however many passes and runs it has: one hanging look costs one bound.
func TestATryJudgesARunOnce(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	for _, content := range []string{"one", "two", "three"} {
		kept.caller.Write("main.go", "package main // "+content+"\n")
		kept.push(t, kept.snapshot(t, ""))
	}
	remote := &countedStall{Repositories: kept.application.Execution.Remote, stalled: run.ID}
	// Without its push in the record only the judgement looks at the run's pushed refs.
	record := &tableRecord{RunRepository: kept.record, hidden: run.ID}
	var passed atomic.Int64
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: record, Remote: remote, RunService: kept.application.Runs, Admit: kept.application.Execution.Intake.TryAdmit,
		ProofBound: 5 * time.Second, Sources: []func(context.Context, uuid.UUID) error{
			func(context.Context, uuid.UUID) error { return errors.New("the source is away") },
			func(context.Context, uuid.UUID) error { return errors.New("the source is away") },
		},
		Now: func() time.Time { return time.Now().Add(time.Duration(passed.Load())) },
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	passed.Store(int64(11 * time.Minute))
	remote.held.Store(true)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.Equal(t, int32(1), remote.looks.Load())
	require.Equal(t, model.RunStateWaiting, kept.run(t, run.ID).State, "a look that hangs leaves the run to the next try")
}

// stuckHeaders is a record in which the headers of some runs' pushes never come; it notes when the
// others are read first.
type stuckHeaders struct {
	*repository.RunRepository
	stalled []uuid.UUID
	clock   *stepClock
	read    map[uuid.UUID]time.Duration
}

func (r *stuckHeaders) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if slices.Contains(r.stalled, run) {
		return model.PushedPack{}, r.clock.hang(ctx)
	}
	if _, again := r.read[run]; !again && r.read != nil {
		r.read[run] = r.clock.at()
	}
	return r.RunRepository.PushedPack(ctx, run)
}

// The reads of a replay lie in its bound, and a replay that ran out of time goes last: a header
// that never comes takes no other push's replay, and several that take a whole pass take none of
// the next.
func TestAHangingHeaderCostsNoOtherPushItsReplay(t *testing.T) {
	t.Parallel()
	const pass, replay = 8 * time.Second, 4 * time.Second
	for name, test := range map[string]struct {
		stuck int
		after time.Duration // the healthy push's header is read
	}{"one": {1, replay}, "a pass full of them": {2, pass}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
			var stuck []uuid.UUID
			for number := range test.stuck {
				kept.caller.Write("main.go", fmt.Sprintf("package main // stuck %d\n", number))
				stuck = append(stuck, kept.push(t, kept.snapshot(t, "")).ID)
			}
			kept.caller.Write("main.go", "package main // healthy\n")
			healthy := kept.push(t, kept.snapshot(t, ""))
			kept.loseRepository(t)
			options := &service.CatchUpOptions{Remote: kept.application.Execution.Remote, RunService: kept.application.Runs, PassBound: pass, ReplayBound: replay}
			record := &stuckHeaders{RunRepository: kept.record, stalled: stuck, clock: catchUpClock(t, options), read: map[uuid.UUID]time.Duration{}}
			options.Record = record
			caughtUp, err := service.NewCatchUp(options)
			require.NoError(t, err)

			require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

			require.NoError(t, caughtUp.Ready(kept.project))
			require.True(t, caughtUp.Assignable(healthy.ID, uuid.Nil), "replayed and proven in the first try")
			for _, run := range stuck {
				require.False(t, caughtUp.Assignable(run, uuid.Nil))
			}
			require.Equal(t, test.after, record.read[healthy.ID], "when the healthy push had its turn")
		})
	}
}

// A lost split run ends its outstanding parts first, one whose files are here too: a family ends
// together.
func TestALostSplitRunEndsItsProvenPartToo(t *testing.T) {
	t.Parallel()
	var record *repository.RunRepository
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, PushedPacks: func(runs *repository.RunRepository) service.PushedPacks {
		record = runs
		return runs
	}})
	project, _ := splitProject(t, application, api.RecipePart{Name: "go", Inputs: []string{"main.go"}}, api.RecipePart{Name: "all"})
	kept := &keeping{intake: &intake{application: application, project: project, caller: testapplication.NewCheckout(t)}, record: record}
	kept.caller.Write("main.go", "package main\n")
	parent := kept.push(t, kept.snapshot(t, ""))
	part := partsOfRun(t, application, parent.ID)["go"]
	remote := application.Execution.Remote
	_, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	kept.requireNoPack(t, parent.ID)
	pin, path := "refs/pins/"+part.ID.String(), remote.Path(kept.project)
	kept.caller.Git("fetch", "--quiet", path, pin+":"+pin)
	kept.loseRepository(t)
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	kept.caller.Git("push", "--quiet", path, pin+":"+pin)
	require.ErrorIs(t, remote.Whole(t.Context(), kept.project, parent.Commit), model.ErrNotFound)
	require.NoError(t, remote.Whole(t.Context(), kept.project, part.Commit))
	options := &service.CatchUpOptions{Record: kept.record, Remote: remote, RunService: application.Runs}
	catchUpClock(t, options) // no table row is a split run, whose end has a bound of its own
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.SummaryFilesLost, kept.run(t, parent.ID).Summary)
	assert.True(t, kept.run(t, part.ID).State.Ended())
	assert.False(t, caughtUp.Assignable(part.ID, parent.ID))
}
