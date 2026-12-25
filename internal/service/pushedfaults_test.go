package service_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// failingWalk fails the first count, so a landed push stays in refs/runs with its run waiting.
type failingWalk struct {
	*git.Repositories
	failed atomic.Bool
}

func (f *failingWalk) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	if f.failed.CompareAndSwap(false, true) {
		return model.TreeTotals{}, errors.New("the count is broken")
	}
	return f.Repositories.Walk(ctx, project, revision, bounds)
}

func failingFirstCount() testapplication.ExecutionOptions {
	return testapplication.ExecutionOptions{Trees: func(remote *git.Repositories) service.Trees { return &failingWalk{Repositories: remote} }}
}

// request is a run that waits for its push.
func (k *keeping) request(t *testing.T) api.RequestedRunItem {
	t.Helper()
	requested, err := k.application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	return *requested
}

func (k *keeping) try(t *testing.T, requested api.RequestedRunItem, commit string) (string, error) {
	t.Helper()
	return k.caller.Push(k.application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
}

func (k *keeping) run(t *testing.T, id uuid.UUID) *model.Run {
	t.Helper()
	run, err := k.application.Runs.ByID(testapplication.Bounded(t), id)
	require.NoError(t, err)
	return run
}

func (k *keeping) requireNoPack(t *testing.T, run uuid.UUID) {
	t.Helper()
	_, err := k.record.PushedPack(t.Context(), run)
	require.ErrorIs(t, err, model.ErrNotFound)
}

func TestAPushThatIsNotQueuedEndsCutOffWithAndWithoutStandbys(t *testing.T) {
	t.Parallel()
	for name, keeps := range map[string]bool{"with standbys": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			options := failingFirstCount()
			options.Idle = true
			if keeps {
				options.PushedPacks = func(record *repository.RunRepository) service.PushedPacks { return record }
			}
			application := testapplication.NewWithExecution(t, postgres, options)
			projectID, _ := project(t, application)
			kept := &keeping{intake: &intake{application: application, project: projectID, caller: testapplication.NewCheckout(t)}}
			kept.caller.Write("main.go", "package main\n")

			output, err := kept.try(t, kept.request(t), kept.snapshot(t, ""))

			require.Error(t, err, output)
		})
	}
}

func TestARefusedPushStillShowsTheHooksMessage(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	parent := kept.snapshot(t, "")
	kept.caller.Write("more", "more")

	output, err := kept.try(t, kept.request(t), kept.snapshot(t, parent))

	require.Error(t, err)
	require.Contains(t, output, "one of the advertised base refs")
	require.Contains(t, output, "[remote rejected]")
}

// Git sends nothing of what another push that is not taken yet brought: the kept body brings it
// all the same, made from the repository.
func TestAKeptBodyBringsWhatTheClientLeftOut(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, failingFirstCount(), 0)
	kept.caller.Write("main.go", "package main\n")
	commit := kept.snapshot(t, "")
	_, err := kept.try(t, kept.request(t), commit)
	require.Error(t, err)

	second := kept.push(t, commit)

	require.Equal(t, model.RunStateQueued, second.State)
	kept.replay(t, standbyRepositories(t), second)
}

// Every way a run ends before it is queued takes its pack along, and a queued or running run
// keeps it: its tree is a base others push on.
func TestAPackGoesWithARunThatEndsWithoutBeingQueued(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	for _, from := range []model.RunState{model.RunStateWaiting, model.RunStateQueued, model.RunStateRunning} {
		for _, ending := range []model.RunState{model.RunStateFinished, model.RunStateCancelled} {
			requested := kept.request(t)
			chunk := model.PushedPack{ReceiveID: uuid.Must(uuid.NewV7()), Chunks: 1, Bytes: 4}
			writeChunk(t, kept.record, chunk.ReceiveID, "body")
			require.NoError(t, kept.record.KeepPushedPack(t.Context(), kept.project, requested.ID, chunk))
			for _, state := range []model.RunState{from, ending} {
				_, err := kept.application.Pool.Exec(t.Context(), `UPDATE runs SET state = $2::text, commit_hash = repeat('1', 40),
					verdict = CASE WHEN $2::text = 'finished' THEN 'errored' END, finished_at = CASE WHEN $2::text = 'finished' THEN now() END,
					cancelled_at = CASE WHEN $2::text = 'cancelled' THEN now() END WHERE id = $1`, requested.ID, state)
				require.NoError(t, err, "%s to %s", from, ending)
			}

			_, err := kept.record.PushedPack(t.Context(), requested.ID)

			if from == model.RunStateWaiting {
				require.ErrorIs(t, err, model.ErrNotFound, "%s to %s", from, ending)
			} else {
				require.NoError(t, err, "%s to %s", from, ending)
			}
		}
	}
}

func TestNoPackIsKeptForARunThatNoLongerWaits(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	requested := kept.request(t)
	_, err := kept.application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: requested.ID}, nil)
	require.NoError(t, err)

	receive := uuid.Must(uuid.NewV7())
	writeChunk(t, kept.record, receive, "body")
	err = kept.record.KeepPushedPack(t.Context(), kept.project, requested.ID, model.PushedPack{ReceiveID: receive, Chunks: 1, Bytes: 4})

	require.ErrorIs(t, err, model.ErrConflict)
	kept.requireNoPack(t, requested.ID)
}

// A server that stopped after the queue's commit and before the base ref writes it at its next
// start, and a second start changes nothing.
func TestAQueuedPushWithoutItsBaseGetsItAtTheNextStart(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	base := kept.base(t, run.ID)
	require.NoError(t, kept.application.Execution.Remote.Discard(t.Context(), kept.project, run.ID))
	require.NoError(t, kept.application.Execution.Remote.Replay(t.Context(), kept.project, run.ID, run.Commit, bytes.NewReader(kept.body(t, run.ID))))
	require.Empty(t, kept.base(t, run.ID))
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)

	go func() { stopped <- kept.application.Execution.Dispatcher.Run(ctx) }()

	require.Eventually(t, func() bool {
		var advertised strings.Builder // no require in a polled condition
		err := kept.application.Execution.Remote.Advertise(context.Background(), kept.project, &advertised)
		return err == nil && strings.Contains(advertised.String(), base+" refs/bases/"+run.ID.String())
	}, 30*time.Second, 20*time.Millisecond)
	cancel()
	require.NoError(t, <-stopped)
	require.NoError(t, kept.application.Execution.Intake.Reaccept(t.Context(), *run))
	require.Equal(t, base, kept.base(t, run.ID))
}

// A kept body's size and digest are proven by the record, and one made again from the repository
// may be larger than the push was: a replay has no bound of its own.
func TestAReplayIsNotBoundByThePushesLimit(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("large", randomContent(t, 64<<10))
	run := kept.push(t, kept.snapshot(t, ""))
	into, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 10})
	require.NoError(t, err)
	require.NoError(t, into.Prepare())

	require.NoError(t, into.Replay(t.Context(), kept.project, run.ID, run.Commit, bytes.NewReader(kept.body(t, run.ID))))
}

func TestAReplayProvesTheRefItMade(t *testing.T) {
	t.Parallel()
	kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
	kept.caller.Write("main.go", "package main\n")
	run := kept.push(t, kept.snapshot(t, ""))
	into, body := standbyRepositories(t), kept.body(t, run.ID)
	require.NoError(t, into.Replay(t.Context(), kept.project, run.ID, run.Commit, bytes.NewReader(body)))

	require.NoError(t, into.Replay(t.Context(), kept.project, run.ID, run.Commit, bytes.NewReader(body)), "there already")
	other := strings.Repeat("1", len(run.Commit))
	err := into.Replay(t.Context(), kept.project, run.ID, other, bytes.NewReader(body))

	require.ErrorContains(t, err, other)
	require.ErrorContains(t, err, run.Commit)
}
