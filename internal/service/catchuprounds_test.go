package service_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/pkg/apiclient"
)

// waitingKept are a kept push whose run waits for its count.
func waitingKept(t *testing.T) (*keeping, *model.Run) {
	t.Helper()
	kept := newKeeping(t, testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees { return &cutOnce{Repositories: remote} }}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	require.Equal(t, model.RunStateWaiting, run.State)
	return kept, run
}

// A standby may hold an accepted push without its base commit, which comes with the base ref only
// after the queue. The catch-up writes it: a later push on that base is replayed, and a closing
// part finds the commit it runs on.
func TestTheBaseCommitsOfAcceptedPushesAreWrittenBeforeAReplay(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	body := kept.body(t, first.ID)
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Replay(t.Context(), kept.project, first.ID, first.Commit, bytes.NewReader(body)))
	path := remote.Path(kept.project)
	kept.caller.Git("-C", path, "update-ref", "refs/accepted/"+first.ID.String(), first.Commit)
	kept.caller.Git("-C", path, "update-ref", "-d", "refs/runs/"+first.ID.String())
	base, err := git.BaseCommitID(first.Tree)
	require.NoError(t, err)
	_, err = remote.TreeOf(t.Context(), kept.project, base)
	require.Error(t, err, "the replica lacks P(T)")
	caughtUp := kept.catchUpWith(t, kept.record)

	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, second)
	_, err = remote.TreeOf(t.Context(), kept.project, base)
	require.NoError(t, err)
}

// A push that landed and was never taken leaves the run's ref outside refs/accepted, and the record
// may no longer have the push to replay. The catch-up takes what the ref names if it is the run's
// commit, and drops it if it is another.
func TestAPushLandedAndNotTakenIsTakenOrDropped(t *testing.T) {
	t.Parallel()
	for name, ofTheRun := range map[string]bool{"of the run's commit": true, "of another commit": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept, first, run := twoDependent(t)
			remote := kept.application.Execution.Remote
			path := remote.Path(kept.project)
			landed := first.Commit
			if ofTheRun {
				landed = run.Commit
			}
			kept.caller.Git("-C", path, "update-ref", "refs/runs/"+run.ID.String(), landed)
			kept.caller.Git("-C", path, "update-ref", "-d", "refs/accepted/"+run.ID.String())
			caughtUp := kept.catchUpWith(t, &tableRecord{RunRepository: kept.record, hidden: run.ID})

			require.NoError(t, caughtUp.Lead(t.Context()))

			require.True(t, caughtUp.Assignable(run.ID, uuid.Nil))
			refs, err := remote.PushedRefs(t.Context(), kept.project, run.ID)
			require.NoError(t, err)
			require.Empty(t, refs.Pushed)
			listed, err := remote.RunCommits(t.Context(), kept.project)
			require.NoError(t, err)
			if ofTheRun {
				require.Equal(t, run.Commit, refs.Accepted)
			} else {
				require.Equal(t, run.Commit, listed[run.ID].Pinned.Commit, "the record's commit, found among the objects")
			}
		})
	}
}

// A replay that fails on this machine proves nothing: the run stays and the next try takes it.
func TestAReplayThatFailsForWantOfNothingEndsNoRun(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	kept.loseRepository(t)
	hook := filepath.Join(kept.application.Execution.DataDirectory, "hooks", "pre-receive")
	require.NoError(t, os.Rename(hook, hook+".away"))
	testprocess.WriteExecutable(t, hook, "#!/bin/sh\nexit 1\n")
	caughtUp := kept.catchUpWith(t, kept.record)

	require.ErrorContains(t, caughtUp.Lead(t.Context()), "got no ref")

	require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
	require.False(t, caughtUp.Assignable(run.ID, uuid.Nil))
	require.NoError(t, os.Rename(hook+".away", hook))
	require.NoError(t, caughtUp.Lead(t.Context()))
	requireCaughtUp(t, kept, caughtUp, run)
}

// A source that fails holds back no source after it, and counts only for what is still missing.
func TestAFailingSourceStopsNoSourceAfterIt(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	kept.loseRepository(t)
	brought := false
	record := &faultyRecord{RunRepository: kept.record, hidden: func(run uuid.UUID) bool { return run == first.ID && !brought }}
	caughtUp := kept.catchUpWith(t, record,
		func(context.Context, uuid.UUID) error { return errors.New("the origin is away") },
		func(context.Context, uuid.UUID) error { brought = true; return nil })

	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, first, second)
}

// An ended run's push that cannot be taken holds nothing up: no source is asked for it.
func TestAnEndedRunsPushAsksNoSource(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	for _, run := range []*model.Run{first, second} {
		_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
		require.NoError(t, err)
	}
	kept.loseRepository(t)
	record := &faultyRecord{RunRepository: kept.record, hidden: func(run uuid.UUID) bool { return run == first.ID }}
	asked := 0
	caughtUp := kept.catchUpWith(t, record, func(context.Context, uuid.UUID) error { asked++; return errors.New("the origin is away") })

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Zero(t, asked)
	require.NoError(t, caughtUp.Ready(kept.project))
}

// A waiting run whose kept push holds another commit than its header names is ended, not left
// waiting for a push that never comes.
func TestAWaitingRunWhoseKeptPushIsAnotherCommitEnds(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	kept.caller.Write("main.go", "package main // another\n")
	other := kept.snapshot(t, "")
	remote := kept.application.Execution.Remote
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), other+":refs/heads/other")
	var body bytes.Buffer
	_, err := remote.PackOf(t.Context(), kept.project, run.ID, other, &body)
	require.NoError(t, err)
	kept.loseRepository(t)

	kept.leadUntilLost(t, run.ID, otherBody{RunRepository: kept.record, body: body.Bytes()})

	ended := kept.run(t, run.ID)
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Equal(t, model.SummaryFilesLost, ended.Summary)
	kept.requireNoPack(t, run.ID)
}

// The push of a waiting run the catch-up replayed is handed to its intake: it would else wait for
// its deadline.
func TestAWaitingRunsReplayedPushIsTaken(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	kept.loseRepository(t)
	caughtUp, err := service.NewCatchUp(&service.CatchUpOptions{
		Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
		Admit: kept.application.Execution.Intake.TryAdmit,
		Woken: func(runs []uuid.UUID) {
			for _, id := range runs {
				_, err := kept.application.Execution.Intake.Reconcile(testapplication.Bounded(t), *kept.run(t, id))
				assert.NoError(t, err)
			}
		},
	})
	require.NoError(t, err)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
}

// A pushed ref that is not the stored push's is nothing: it is dropped and the stored push taken,
// its run does not end.
func TestAStrayPushedRefEndsNoRunAtACatchUp(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	kept.caller.Write("main.go", "package main // another\n")
	other := kept.snapshot(t, "")
	remote := kept.application.Execution.Remote
	kept.loseRepository(t)
	require.NoError(t, remote.Ensure(t.Context(), kept.project))
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), other+":"+run.RefName())
	caughtUp := kept.catchUpWith(t, kept.record)

	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, run)
}

// A push that landed and was not taken before its server ended is taken at the catch-up, even one
// that is no longer kept.
func TestALandedPushIsTakenAtACatchUp(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Discard(t.Context(), kept.project, run.ID))
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), run.Commit+":"+run.RefName())
	caughtUp := kept.catchUp(t, withoutPushes{kept.record})

	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, run)
}

// commitHeld is a repository in which the wholeness of one commit is never answered.
type commitHeld struct {
	*git.Repositories
	commit string
	clock  *stepClock
}

func (h commitHeld) Whole(ctx context.Context, project uuid.UUID, object string) error {
	if object == h.commit {
		return h.clock.hang(ctx)
	}
	return h.Repositories.Whole(ctx, project, object)
}

// replayHeld is a repository whose replay never ends by itself.
type replayHeld struct {
	*git.Repositories
	clock *stepClock
}

func (r replayHeld) Replay(ctx context.Context, _, _ uuid.UUID, _ string, _ io.Reader) error {
	return r.clock.hang(ctx)
}

// steppedCatchUp is a catch-up whose clock the test moves.
func steppedCatchUp(t *testing.T, kept *keeping, options *service.CatchUpOptions) (*service.CatchUp, func()) {
	t.Helper()
	var passed atomic.Int64
	options.Record, options.RunService = kept.record, kept.application.Runs
	options.Now = func() time.Time { return time.Now().Add(time.Duration(passed.Load())) }
	created, err := service.NewCatchUp(allBounded(t, options))
	require.NoError(t, err)
	return created, func() { passed.Store(int64(11 * time.Minute)) }
}

// A proof that hangs is that run's passing failure after its own bound: the project opens, and the
// run is lost only once the catch-up is 10 minutes old.
func TestAHangingProofOpensItsProjectAndLosesItsRunOnlyByTime(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	remote := kept.application.Execution.Remote
	kept.caller.Git("push", "--quiet", remote.Path(kept.project), commit+":refs/heads/seed")
	run := takeRef(t, kept.application, commit)
	require.NoError(t, remote.Unpin(t.Context(), kept.project, run.ID))
	options := &service.CatchUpOptions{}
	options.Remote = commitHeld{Repositories: remote, commit: commit, clock: catchUpClock(t, options)}
	caughtUp, later := steppedCatchUp(t, kept, options)

	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

	require.NoError(t, caughtUp.Ready(kept.project))
	require.False(t, caughtUp.Assignable(run.ID, uuid.Nil))
	require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
	later()
	require.NoError(t, caughtUp.Lead(t.Context()))
	require.Equal(t, model.SummaryFilesLost, kept.run(t, run.ID).Summary)
}

// A pass cut short by its bound opens its project like any other and loses nobody by proof, not
// even a run whose files it did not look for. A header that hangs leaves nothing but the cut to
// tell: that no file of either run is here is proven, and no step has failed.
func TestAPassOutOfTimeLosesNoRunByProof(t *testing.T) {
	t.Parallel()
	for name, header := range map[string]bool{"replays that hang": false, "a header that hangs": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kept, first, second := twoDependent(t)
			kept.loseRepository(t)
			options := &service.CatchUpOptions{Record: kept.record, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs, PassBound: 5 * time.Second}
			clock := catchUpClock(t, options)
			if header {
				options.Record = &stuckHeaders{RunRepository: kept.record, stalled: []uuid.UUID{first.ID}, clock: clock}
			} else {
				options.Remote = replayHeld{Repositories: kept.application.Execution.Remote, clock: clock}
			}
			caughtUp, err := service.NewCatchUp(options)
			require.NoError(t, err)

			require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)

			require.NoError(t, caughtUp.Ready(kept.project))
			for _, run := range []*model.Run{first, second} {
				require.False(t, caughtUp.Assignable(run.ID, uuid.Nil))
				require.Equal(t, model.RunStateQueued, kept.run(t, run.ID).State)
			}
		})
	}
}

// While a push holds its run's admission, that push decides: the project opens and the run is
// neither replayed nor ended, however old the catch-up is.
func TestAPushThatHoldsItsRunsAdmissionDecides(t *testing.T) {
	t.Parallel()
	kept, run := waitingKept(t)
	kept.loseRepository(t)
	var held atomic.Bool
	held.Store(true)
	var woken []uuid.UUID
	options := &service.CatchUpOptions{
		Remote: kept.application.Execution.Remote,
		Admit: func(run uuid.UUID) (func(), bool) {
			if held.Load() {
				return nil, false
			}
			return kept.application.Execution.Intake.TryAdmit(run)
		},
		Woken: func(runs []uuid.UUID) { woken = append(woken, runs...) },
	}
	caughtUp, later := steppedCatchUp(t, kept, options)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	require.NoError(t, caughtUp.Ready(kept.project))
	later()
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	require.Equal(t, model.RunStateWaiting, kept.run(t, run.ID).State)
	// Its push over, the next pass of a young catch-up takes it.
	caughtUp, _ = steppedCatchUp(t, kept, options)
	require.ErrorIs(t, caughtUp.Lead(t.Context()), model.ErrCatchingUp)
	held.Store(false)

	require.NoError(t, caughtUp.Lead(t.Context()))

	require.Equal(t, []uuid.UUID{run.ID}, woken)
}

// The push of an ended run that only a pin still names gets its base written, so that a later push
// on that base is replayed.
func TestTheBaseOfAnEndedRunsPinnedPushIsWritten(t *testing.T) {
	t.Parallel()
	kept, first, second := twoDependent(t)
	body := kept.body(t, first.ID)
	_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: first.ID}, nil)
	require.NoError(t, err)
	kept.loseRepository(t)
	remote := kept.application.Execution.Remote
	require.NoError(t, remote.Replay(t.Context(), kept.project, first.ID, first.Commit, bytes.NewReader(body)))
	path := remote.Path(kept.project)
	kept.caller.Git("-C", path, "update-ref", "refs/pins/"+first.ID.String(), first.Commit)
	kept.caller.Git("-C", path, "update-ref", "-d", "refs/runs/"+first.ID.String())
	caughtUp := kept.catchUpWith(t, &faultyRecord{RunRepository: kept.record, hidden: func(run uuid.UUID) bool { return run == first.ID }})

	require.NoError(t, caughtUp.Lead(t.Context()))

	requireCaughtUp(t, kept, caughtUp, second)
}

// A waiting run whose push is stored while its ref is not here is neither queued nor without a
// push: its deadline tries again instead of ending it for want of one.
func TestTheDeadlineEndsNoRunWhosePushIsKeptAndNotHere(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	trees := &cutWhenArmed{}
	trees.armed.Store(true)
	kept := newDispatchingKeeping(t, testapplication.ExecutionOptions{AfterFunc: timer.AfterFunc, Trees: func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	require.Equal(t, model.RunStateWaiting, run.State)
	path := kept.application.Execution.Remote.Path(kept.project)
	// The running dispatcher's own intake may be at work in it.
	require.Eventually(t, func() bool { return os.RemoveAll(path) == nil }, testapplication.AwaitDeadline, 10*time.Millisecond)
	require.NoError(t, kept.application.Execution.Remote.Ensure(t.Context(), kept.project))

	// The running dispatcher's own intake may hold the run for a moment: ErrPushInFlight.
	require.Eventually(t, func() bool {
		_, err := kept.application.Execution.Intake.Reconcile(t.Context(), *run)
		return errors.Is(err, service.ErrPushKept)
	}, testapplication.AwaitDeadline, 10*time.Millisecond)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	timer.fireAll()

	kept.application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": run.ID.String(), "run.expire": "its intake failed for a moment; tried again"})
	require.Equal(t, model.RunStateWaiting, kept.run(t, run.ID).State)
}
