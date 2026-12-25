package service_test

import (
	"bytes"
	"context"
	"runtime/debug"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A split run is not here without the base commit a closing part runs on, its own ref being here
// already: neither it nor a closing part made later goes out.
func TestASplitRunWithoutItsBaseCommitIsNotHere(t *testing.T) {
	t.Parallel()
	kept, parent, parts := splitKept(t, seededClosingProject, api.RecipePart{Name: "lint"})
	application := kept.application
	finishPart(t, application, parts["lint"], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	base, err := git.BaseCommitID(parent.Tree)
	require.NoError(t, err)
	require.NotEqual(t, base, parent.Commit)
	remote := application.Execution.Remote
	kept.loseRepository(t)
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), parent.Commit+":refs/accepted/"+parent.ID.String())
	caughtUp, _ := steppedCatchUp(t, kept, &service.CatchUpOptions{Remote: failingBases{remote}})

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.ErrorIs(t, remote.Whole(t.Context(), kept.project, base), model.ErrNotFound)
	require.False(t, caughtUp.Assignable(parent.ID, uuid.Nil))
	settling, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Remote: remote, Logs: application.Execution.Logs, Emitter: application.Events})
	require.NoError(t, err)
	require.NoError(t, settling.Settle(t.Context(), parent.ID))
	closing := partsOfRun(t, application, parent.ID)["closing"]
	require.Equal(t, base, closing.Commit)
	require.False(t, caughtUp.Assignable(closing.ID, parent.ID))
}

// The commit's tree is read from the repository: a waiting push whose commit is of another tree
// than its header's is never here, and its intake cannot queue it behind the catch-up's back.
func TestAWaitingPushOfAnotherTreeThanItsHeadersNeverGoesOut(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	_, err := kept.application.Pool.Exec(t.Context(), "UPDATE pushed_packs SET tree=tip WHERE run_id=$1", run.ID)
	require.NoError(t, err)
	intake := kept.application.Execution.Intake
	var moved bool
	var queuing error
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		Admit: func(id uuid.UUID) (func(), bool) {
			release, admitted := intake.TryAdmit(id)
			return func() {
				release()
				if !moved {
					moved = true
					_, queuing = intake.Reconcile(testapplication.Bounded(t), *run)
				}
			}, admitted
		},
	})
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.True(t, moved)
	require.Error(t, queuing)
	require.Equal(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
	require.False(t, caughtUp.Assignable(run.ID, uuid.Nil))
}

// A waiting run of a former leader is held from the start: queued by this leader's intake before
// the catch-up let it out it is not assigned, and ended by the catch-up it stays held.
func TestAWaitingRunOfAFormerLeaderIsHeldWhoeverQueuesIt(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	intake := kept.application.Execution.Intake
	record := &otherTip{RunRepository: kept.record}
	release, admitted := intake.TryAdmit(run.ID)
	require.True(t, admitted)
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs, Admit: intake.TryAdmit,
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	release()
	taken, err := intake.Reconcile(t.Context(), *run)
	require.NoError(t, err)
	require.True(t, taken.Queued())
	require.False(t, caughtUp.Assignable(run.ID, uuid.Nil), "queued, not let out")
	record.commit = kept.base(t, run.ID)
	record.armed.Store(true)
	running, err := kept.application.Runs.Start(t.Context(), run.ID, model.Start{
		ImageDigest: testapplication.DigestOf(sandboxImage), Tree: taken.Run.Tree, WorkspaceCommit: record.commit, ExecutionPolicy: kept.application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	sent := service.WithheldAssignment(t, *running, caughtUp)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
	require.False(t, caughtUp.Assignable(run.ID, uuid.Nil))
	require.Empty(t, sent())
}

// refusingAccept is a repository whose every accept fails.
type refusingAccept struct{ *git.Repositories }

func (refusingAccept) Accept(context.Context, uuid.UUID, uuid.UUID, model.Snapshot, bool) error {
	return errInterrupted
}

// Where only the header read at the start of the last look fails, nothing is ended in that try;
// the next one finds the commit another run brought, and the ref it wrote keeps the run although
// the accept fails.
func TestAnUnreadableHeaderAtTheLastLookEndsNothing(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	pack := kept.pack(t, run.ID)
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	record := &headerFailsOnce{tableRecord: &tableRecord{RunRepository: kept.record, away: pack.ReceiveID}}
	now := time.Now()
	attempts := 0
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: record, Remote: refusingAccept{remote}, RunService: kept.application.Runs,
		Now: func() time.Time { return now },
		Admit: func(id uuid.UUID) (func(), bool) {
			// The first two are the passes' replays; late, the third is refused and the fourth the
			// last look's.
			switch attempts++; attempts {
			case 3:
				return nil, false
			case 4:
				record.armed.Store(true)
			}
			return kept.application.Execution.Intake.TryAdmit(id)
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	require.Equal(t, 2, attempts)
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), pack.Tip+":refs/accepted/"+uuid.NewString())
	now = now.Add(11 * time.Minute)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.Equal(t, 4, attempts)
	require.False(t, record.armed.Load(), "the last look's read failed")
	require.False(t, kept.run(t, run.ID).State.Ended())

	require.NoError(t, caughtUp.Lead(t.Context()))

	refs, err := remote.PushedRefs(t.Context(), kept.project, run.ID)
	require.NoError(t, err)
	require.Equal(t, pack.Tip, refs.Pushed)
	require.False(t, kept.run(t, run.ID).State.Ended())
	require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
}

// countedWhole is a repository whose lookups hang once armed, counted.
type countedWhole struct {
	*git.Repositories
	clock *stepClock
	armed atomic.Bool
	looks atomic.Int32
}

func (r *countedWhole) Whole(ctx context.Context, project uuid.UUID, object string) error {
	if !r.armed.Load() {
		return r.Repositories.Whole(ctx, project, object)
	}
	r.looks.Add(1)
	return r.clock.hang(ctx)
}

// The last look asks once for the commit another run brought, a waiting run's and a queued
// one's: a lookup that hangs costs its bound once under the run's admission.
func TestTheLastLookAsksForACommitOnce(t *testing.T) {
	t.Parallel()
	for name, kind := range map[string]func(*testing.T) (*keeping, *model.Run){"waiting": waitingKept, "running": runningKept} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept, run := kind(t)
			pack := kept.pack(t, run.ID)
			kept.loseRepository(t)
			remote := &countedWhole{Repositories: kept.application.Execution.Remote}
			now := time.Now()
			attempts := 0
			options := &service.CatchUpOptions{
				Record: &tableRecord{RunRepository: kept.record, away: pack.ReceiveID}, RunService: kept.application.Runs,
				Now: func() time.Time { return now },
				Admit: func(id uuid.UUID) (func(), bool) {
					if attempts++; attempts == 4 {
						remote.armed.Store(true)
					}
					return kept.application.Execution.Intake.TryAdmit(id)
				},
			}
			remote.clock = catchUpClock(t, options)
			options.Remote = remote
			caughtUp, err := service.NewCatchUp(options)
			require.NoError(t, err)
			require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
			require.Equal(t, 2, attempts)
			now = now.Add(11 * time.Minute)

			_ = caughtUp.Lead(t.Context())

			require.Equal(t, int32(1), remote.looks.Load())
		})
	}
}

// secondReadFails is a record whose header of a push can be read once more, then no more.
type secondReadFails struct {
	*tableRecord
	armed atomic.Bool
	reads atomic.Int32
}

func (r *secondReadFails) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	if r.armed.Load() && r.reads.Add(1) > 1 {
		return model.PushedPack{}, errInterrupted
	}
	return r.tableRecord.PushedPack(ctx, run)
}

// The last look reads a header once and replays with it: a later read cannot take back what that
// one said.
func TestTheLastLookReadsAHeaderOnce(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	pack := kept.pack(t, run.ID)
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	record := &secondReadFails{tableRecord: &tableRecord{RunRepository: kept.record, away: pack.ReceiveID}}
	now := time.Now()
	attempts := 0
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: record, Remote: remote, RunService: kept.application.Runs, Now: func() time.Time { return now },
		Admit: func(id uuid.UUID) (func(), bool) {
			switch attempts++; attempts {
			case 3:
				return nil, false
			case 4:
				record.armed.Store(true)
			}
			return kept.application.Execution.Intake.TryAdmit(id)
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	require.Equal(t, 2, attempts)
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), pack.Tip+":refs/accepted/"+uuid.NewString())
	now = now.Add(11 * time.Minute)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, int32(1), record.reads.Load())
	require.False(t, kept.run(t, run.ID).State.Ended())
	require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
}

// admittedTrees is a repository that notes every tree read while no admission is held.
type admittedTrees struct {
	*git.Repositories
	held    atomic.Bool
	outside atomic.Int32
}

func (r *admittedTrees) TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	if !r.held.Load() {
		r.outside.Add(1)
	}
	return "", errInterrupted
}

// A run this leader's own intake took on is looked at for here under its admission only: with that
// taken by another, its repository is not read.
func TestARunTakenOnIsLookedAtUnderItsAdmission(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	intake := kept.application.Execution.Intake
	remote := &admittedTrees{Repositories: kept.application.Execution.Remote}
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: kept.record, Remote: remote, RunService: kept.application.Runs,
		Admit: func(id uuid.UUID) (func(), bool) {
			release, admitted := intake.TryAdmit(id)
			if !admitted {
				return nil, false
			}
			remote.held.Store(true)
			return func() { remote.held.Store(false); release() }, true
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	taken, err := intake.Reconcile(t.Context(), *run)
	require.NoError(t, err)
	require.True(t, taken.Queued())
	release, admitted := intake.TryAdmit(run.ID)
	require.True(t, admitted)
	defer release()

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.Zero(t, remote.outside.Load())
}

// slowFirst is a repository where the first run's replay runs out of its time and then finds the
// commit, and every tree read fails; order is which runs' refs were asked for.
type slowFirst struct {
	*git.Repositories
	clock *stepClock
	slow  uuid.UUID
	order []uuid.UUID
}

func (r *slowFirst) PushedRefs(ctx context.Context, _, run uuid.UUID) (model.PushedRefs, error) {
	r.order = append(r.order, run)
	if run == r.slow {
		return model.PushedRefs{}, r.clock.hang(ctx)
	}
	return model.PushedRefs{}, errInterrupted
}

func (*slowFirst) TreeOf(context.Context, uuid.UUID, string) (string, error) {
	return "", errInterrupted
}

// A replay that ran out of time in one of its stages goes last, whatever its later stages did.
func TestAReplayThatRanOutOfTimeInOneStageGoesLast(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	remote := &slowFirst{Repositories: kept.application.Execution.Remote, slow: first.ID}
	options := &service.CatchUpOptions{}
	remote.clock = catchUpClock(t, options)
	options.Remote = remote
	caughtUp, _ := steppedCatchUp(t, kept, options)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.Equal(t, []uuid.UUID{first.ID, second.ID, second.ID, first.ID}, remote.order)
}

// releaseOrder is a repository that holds the second run's proof back until one state read, the
// first after that refusal, has failed: the first run's at its letting out.
type releaseOrder struct {
	*git.Repositories
	second        string
	armed, failed atomic.Bool
}

func (r *releaseOrder) EnsureBaseCommits(ctx context.Context, project uuid.UUID, trees []string) error {
	if len(trees) == 1 && trees[0] == r.second && !r.failed.Load() {
		r.armed.Store(true) // the next statement is the first run's letting out
		return errInterrupted
	}
	return r.Repositories.EnsureBaseCommits(ctx, project, trees)
}

func (r *releaseOrder) fault(context.Context) error {
	if r.armed.Swap(false) {
		r.failed.Store(true)
		return errInterrupted
	}
	return nil
}

// A state read that fails before its bound puts its run behind the others at the next letting
// out, as one that hangs does.
func TestAnInterruptedStateReadGoesLast(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main // one\n")
	first := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("main.go", "package main // two\n")
	second := kept.push(t, kept.snapshot(t, ""))
	remote := &releaseOrder{Repositories: kept.application.Execution.Remote, second: second.Tree}
	var caughtUp *service.CatchUp
	var out uuid.UUID
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: withoutPushes{kept.record}, Remote: remote, RunService: faultyRuns(t, kept.application, remote.Repositories, remote.fault),
		Wake: func() {
			for _, run := range []uuid.UUID{first.ID, second.ID} {
				if out == uuid.Nil && caughtUp.Assignable(run, uuid.Nil) {
					out = run
				}
			}
		},
	})
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.True(t, remote.failed.Load())
	require.Equal(t, second.ID, out)
}

// The last admission reads its run once and ends it by that state.
func TestTheLastLookEndsByTheStateItRead(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	record := &tableRecord{RunRepository: kept.record, away: kept.pack(t, run.ID).ReceiveID}
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	now := time.Now()
	attempts, reads := 0, 0
	runs := faultyRuns(t, kept.application, remote, func(context.Context) error {
		if attempts == 4 && bytes.Contains(debug.Stack(), []byte("(*RunService).ByID(")) {
			if reads++; reads > 1 {
				return errInterrupted
			}
		}
		return nil
	})
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: record, Remote: remote, RunService: runs, Now: func() time.Time { return now },
		Admit: func(id uuid.UUID) (func(), bool) {
			attempts++
			return kept.application.Execution.Intake.TryAdmit(id)
		},
	})
	require.NoError(t, err)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	require.Equal(t, 2, attempts)
	now = now.Add(11 * time.Minute)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, 1, reads)
	require.Equal(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
}

// hangingTrees is a repository whose tree reads hang once armed, counted; before, they fail.
type hangingTrees struct {
	*git.Repositories
	clock *stepClock
	armed atomic.Bool
	looks atomic.Int32
}

func (r *hangingTrees) TreeOf(ctx context.Context, _ uuid.UUID, _ string) (string, error) {
	if !r.armed.Load() {
		return "", errInterrupted
	}
	r.looks.Add(1)
	return "", r.clock.hang(ctx)
}

// A tree is asked for once under an admission, a waiting run's and a queued one's: a read that
// hangs costs its bound once.
func TestTheLastLookAsksForATreeOnce(t *testing.T) {
	t.Parallel()
	for name, run := range map[string]struct {
		kept func(*testing.T) (*keeping, *model.Run)
		last int // the admission that is the last look's
	}{"waiting": {waitingKept, 4}, "running": {runningKept, 7}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept, _ := run.kept(t)
			remote := &hangingTrees{Repositories: kept.application.Execution.Remote}
			now := time.Now()
			attempts := 0
			options := &service.CatchUpOptions{
				Record: kept.record, RunService: kept.application.Runs,
				Now: func() time.Time { return now },
				Admit: func(id uuid.UUID) (func(), bool) {
					attempts++
					remote.armed.Store(attempts == run.last)
					return kept.application.Execution.Intake.TryAdmit(id)
				},
			}
			remote.clock = catchUpClock(t, options)
			options.Remote = remote
			caughtUp, err := service.NewCatchUp(options)
			require.NoError(t, err)
			require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
			now = now.Add(11 * time.Minute)

			_ = caughtUp.Lead(t.Context())

			require.Equal(t, int32(1), remote.looks.Load())
		})
	}
}

// slowOnce is a repository whose first tree read, the first run's, runs out of time, and every
// later one fails at once; order is which commits were asked for.
type slowOnce struct {
	*git.Repositories
	clock *stepClock
	order []string
}

func (r *slowOnce) TreeOf(ctx context.Context, _ uuid.UUID, commit string) (string, error) {
	r.order = append(r.order, commit)
	if len(r.order) == 1 {
		return "", r.clock.hang(ctx)
	}
	return "", errInterrupted
}

// A proof that ran out of time stays last until one succeeds: a quick failure behind it does not
// put it first again.
func TestASlowProofStaysLastThroughAQuickFailure(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	for _, run := range []*model.Run{first, second} {
		_, err := kept.application.Runs.Start(t.Context(), run.ID, model.Start{
			ImageDigest: testapplication.DigestOf(sandboxImage), Tree: run.Tree, WorkspaceCommit: run.Commit, ExecutionPolicy: kept.application.Execution.Policy,
		}, model.Stages{})
		require.NoError(t, err)
	}
	_, err := kept.record.SweepPushedPacks(t.Context(), time.Now().Add(time.Hour))
	require.NoError(t, err)
	remote := &slowOnce{Repositories: kept.application.Execution.Remote}
	options := &service.CatchUpOptions{Record: kept.record, RunService: kept.application.Runs, Admit: kept.application.Execution.Intake.TryAdmit}
	remote.clock = catchUpClock(t, options)
	options.Remote = remote
	caughtUp, err := service.NewCatchUp(options)
	require.NoError(t, err)

	for range 2 {
		require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	}

	require.Equal(t, []string{first.Commit, second.Commit, second.Commit, first.Commit, second.Commit, first.Commit}, remote.order)
}
