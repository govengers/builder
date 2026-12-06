package service_test

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// openWindow runs a collection's window in the project's repository that stays in its drain: a
// hold of the test's keeps the lock shared while the window holds the gate closed (B117). It
// answers the window's end and the release of the hold, which lets the window run.
func openWindow(t *testing.T, application *testapplication.Application, project uuid.UUID) (time.Time, func()) {
	t.Helper()
	remote := application.Execution.Remote
	_, release, err := remote.Hold(t.Context(), project, model.HoldIntake)
	require.NoError(t, err)
	collected := make(chan model.Collection, 1)
	go func() {
		collected <- remote.Collect(context.WithoutCancel(t.Context()), project, model.CollectOptions{
			Drain: time.Minute, Bound: func(int64) time.Duration { return time.Minute },
			Admit: func(context.Context, int64, int64) (func(), error) { return func() {}, nil },
		})
	}()
	// The window notes its end before it closes the gate: open means a hold is refused, so a push
	// cannot take its hold between the two (the test's own intake hold keeps the lock, not the gate).
	require.Eventually(t, func() bool {
		_, released, err := remote.TryHold(t.Context(), project, model.HoldIntake)
		if err == nil {
			released()
		}
		return errors.Is(err, model.ErrObjectsCollected)
	}, 10*time.Second, 10*time.Millisecond, "the window closes the gate")
	end, running := remote.WindowEnd(project)
	require.True(t, running, "the window notes its end before it closes the gate")
	ended := false
	finish := func() {
		if !ended {
			ended = true
			release()
			<-collected
		}
	}
	t.Cleanup(finish)
	return end, finish
}

// postPack posts a receive-pack request of the run as git does and answers the response's status
// and header.
func postPack(t *testing.T, application *testapplication.Application, requested *api.RequestedRunItem) (int, http.Header) {
	t.Helper()
	return postBody(t, application, requested, strings.NewReader("0000"), "")
}

// postBody posts body as a receive-pack request of the run, in encoding (empty: none).
func postBody(t *testing.T, application *testapplication.Application, requested *api.RequestedRunItem, body io.Reader, encoding string) (int, http.Header) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, application.Server.URL+"/git/builder.git/git-receive-pack", body)
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/x-git-receive-pack-request")
	if encoding != "" {
		request.Header.Set("Content-Encoding", encoding)
	}
	request.SetBasicAuth(requested.ID.String(), *requested.PushToken)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response.StatusCode, response.Header
}

// A push that cannot take its hold within its bound while a window runs is answered 503 before
// receive-pack reads a byte, with Retry-After and the window's end; the run records that end, its
// deadline moves past it plus the drain's bound, and a push after the window lands (B66, B117).
func TestAPushAWindowRefusesIsAnswered503AndMovesItsDeadline(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		AfterFunc: timer.AfterFunc, PushHoldTimeout: 200 * time.Millisecond, WaitingDeadline: time.Minute,
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	end, finish := openWindow(t, application, projectID)

	status, header := postPack(t, application, requested)
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.Equal(t, end.UTC().Format(time.RFC3339), header.Get("Builder-Maintenance-Until"))
	retryAfter, err := strconv.Atoi(header.Get("Retry-After"))
	require.NoError(t, err)
	require.InDelta(t, time.Until(end).Seconds(), retryAfter, 2)
	application.Events.AwaitFields(t, map[string]string{"name": "http.request", "git.push": "maintenance"})

	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, run.State)
	require.NotNil(t, run.MaintenanceUntil)
	require.True(t, end.Equal(*run.MaintenanceUntil), "the run records the window's end")
	moved := testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	require.InDelta(t, time.Until(end.Add(30*time.Second)).Seconds(), moved.Seconds(), 2, "the deadline moved past the window's end and the drain")
	item, err := application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.NotNil(t, item.MaintenanceUntil)
	require.True(t, end.Equal(*item.MaintenanceUntil), "the API names the window's end")

	finish()
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, requested.ID).Verdict)
}

// A run whose deadline a window moved and that got no push by it ends errored, without a commit,
// its summary naming the window's end, never cancelled "no push received" (B66, B117).
func TestARunWhoseDeadlineAWindowMovedEndsErroredUnderMaintenance(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		AfterFunc: timer.AfterFunc, PushHoldTimeout: 200 * time.Millisecond, WaitingDeadline: time.Minute,
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	end, finish := openWindow(t, application, projectID)
	status, _ := postPack(t, application, requested)
	require.Equal(t, http.StatusServiceUnavailable, status)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed") // moved
	finish()

	timer.fireAll()
	summary := model.SummaryMaintenance(end)
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": summary})
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, run.State)
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Empty(t, run.Commit, "no push, no commit")
	require.Equal(t, summary, run.Summary)
	require.Contains(t, summary, end.UTC().Format(time.RFC3339)+" at the latest")
}

// The intake of a run with ref that meets a window moves the run's deadline past the window's
// end and waits it out: the run is taken once the window ended (B117).
func TestARefRunsIntakeWaitsOutAWindow(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{AfterFunc: timer.AfterFunc})
	projectID, commit := project(t, application)
	end, finish := openWindow(t, application, projectID)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		look, cancel := context.WithTimeout(t.Context(), 5*time.Second) // a look of the pool, never one left behind
		defer cancel()
		run, err := application.Runs.ByID(look, requested.ID)
		return err == nil && run.MaintenanceUntil != nil && run.MaintenanceUntil.Equal(end)
	}, 10*time.Second, 20*time.Millisecond, "the intake moved the deadline")
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, run.State, "the intake waits for the window")

	finish()
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, requested.ID).Verdict)
}

// The moved deadline is the run's record: the next start arms it again, not the request's
// (B66, B117).
func TestAMovedDeadlineOutlastsARestart(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		AfterFunc: timer.AfterFunc, PushHoldTimeout: 200 * time.Millisecond, WaitingDeadline: time.Minute,
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	end, finish := openWindow(t, application, projectID)
	status, _ := postPack(t, application, requested)
	require.Equal(t, http.StatusServiceUnavailable, status)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed") // moved
	finish()

	restarted := newClock(t)
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{ // the next start
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{},
		AnswerService: application.Execution.Answers, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Minute,
		AfterFunc: restarted.AfterFunc, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	armed := testapplication.Receive(t, restarted.armed, testapplication.AwaitDeadline, "restarted.armed")
	cancel()
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))
	require.InDelta(t, time.Until(end.Add(30*time.Second)).Seconds(), armed.Seconds(), 2, "armed at the moved deadline")
}

// A push a window refuses reads no byte of its body, whatever the body: a real pack, under
// http.postBuffer and over it (git's probe first), lands nothing; a body that never comes, plain
// or a gzip stream whose header stalls, is answered within the hold's bound (B117).
func TestAPushAWindowRefusesReadsNoByte(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{PushHoldTimeout: 200 * time.Millisecond, Idle: true})
	projectID, _ := project(t, application)
	openWindow(t, application, projectID)
	request := func() *api.RequestedRunItem {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		return requested
	}
	for _, size := range []int{16, 3 << 20} { // the second over git's default http.postBuffer of 1 MiB
		requested := request()
		caller := testapplication.NewCheckout(t)
		content := make([]byte, size)
		_, err := rand.Read(content)
		require.NoError(t, err)
		caller.Write("main.go", string(content))
		commit := caller.Snapshot()
		output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
		require.Error(t, err, "%d bytes: refused", size)
		require.Contains(t, output, "503")
		application.Events.AwaitFields(t, map[string]string{"name": "http.request", "run.id": requested.ID.String(), "git.push": "maintenance", "git.request_bytes": "0"})
		refs := caller.Git("ls-remote", application.Execution.Remote.Path(projectID), requested.RefName)
		require.Empty(t, refs, "%d bytes: nothing landed", size)
	}
	for _, encoding := range []string{"", "gzip"} {
		requested := request()
		stalled, writer := io.Pipe() // a body that never comes
		t.Cleanup(func() { _ = writer.Close() })
		began := time.Now()
		status, _ := postBody(t, application, requested, stalled, encoding)
		require.Equal(t, http.StatusServiceUnavailable, status, "encoding %q", encoding)
		require.Less(t, time.Since(began), 10*time.Second, "within the hold's bound, not the body's stall")
		application.Events.AwaitFields(t, map[string]string{"name": "http.request", "run.id": requested.ID.String(), "git.push": "maintenance", "git.request_bytes": "0"})
	}
}

// The record takes a run without a commit past waiting only finished errored by a window's moved
// deadline: a queued or running one with a maintenance end is refused (B66).
func TestOnlyAFinishedErroredRunWithAMaintenanceEndHasNoCommit(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Runs.RecordMaintenance(t.Context(), requested.ID, time.Now().Add(time.Minute)))
	for _, moved := range []string{
		"UPDATE runs SET state = 'queued', queued_at = now() WHERE id = $1",
		"UPDATE runs SET state = 'running', queued_at = now(), started_at = now() WHERE id = $1",
	} {
		_, err := application.Pool.Exec(t.Context(), moved, requested.ID)
		var violation *pgconn.PgError
		require.ErrorAs(t, err, &violation, moved)
		require.Equal(t, "23514", violation.Code, "a check violation")
		require.Equal(t, "runs_commit", violation.ConstraintName)
	}
	_, err = application.Runs.ExpireUnderMaintenance(t.Context(), requested.ID, *mustRun(t, application, requested.ID).MaintenanceUntil)
	require.NoError(t, err, "finished errored without a commit")
}

func mustRun(t *testing.T, application *testapplication.Application, id uuid.UUID) *model.Run {
	t.Helper()
	run, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	return run
}

// The end of a waiting deadline is guarded on the deadline it expired for: a window that moved it
// meanwhile wins, and the run waits on (B66, B117).
func TestADeadlineEndLosesToAWindowThatMovedIt(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	first := time.Now().Add(time.Minute).Truncate(time.Second)
	require.NoError(t, application.Runs.RecordMaintenance(t.Context(), requested.ID, first))

	_, err = application.Runs.ExpireWaiting(t.Context(), requested.ID, model.SummaryNoPush, nil)
	require.ErrorIs(t, err, service.ErrDeadlineMoved, "armed before any window: the window's end wins")
	require.NoError(t, application.Runs.RecordMaintenance(t.Context(), requested.ID, first.Add(time.Minute)))
	_, err = application.Runs.ExpireUnderMaintenance(t.Context(), requested.ID, first)
	require.ErrorIs(t, err, service.ErrDeadlineMoved, "armed for the first window: the later one wins")
	require.Equal(t, model.RunStateWaiting, mustRun(t, application, requested.ID).State)
}

// steppedClock is a deadline clock whose timers a test fires one by one, stopped or not: a timer
// that fired just before its stop. Its arms are reported like clock's, never waiting for a reader.
type steppedClock struct {
	*clock
}

func (c steppedClock) AfterFunc(delay time.Duration, work func()) func() bool {
	c.clock.AfterFunc(delay, work)
	return func() bool { return true }
}

func (c steppedClock) fire(index int) {
	c.mutex.Lock()
	work := c.work[index]
	c.mutex.Unlock()
	work()
}

// A deadline whose timer fired just before a window's later deadline replaced it ends nothing:
// the later one decides (B117).
func TestAReplacedDeadlineThatFiredEndsNothing(t *testing.T) {
	t.Parallel()
	timer := steppedClock{clock: newClock(t)}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		AfterFunc: timer.AfterFunc, PushHoldTimeout: 200 * time.Millisecond, WaitingDeadline: time.Minute,
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	openWindow(t, application, projectID)
	status, _ := postPack(t, application, requested)
	require.Equal(t, http.StatusServiceUnavailable, status)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed") // the later deadline

	timer.fire(0) // the first deadline's timer, fired before its stop
	timer.fire(0)
	require.Never(t, func() bool {
		// The look may outlive the test by one tick (require.Never leaves its last one running), so
		// not the test's context, but a bound of its own: the pool's close in the cleanup waits for it.
		look, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		run, err := application.Runs.ByID(look, requested.ID)
		return err == nil && run.State != model.RunStateWaiting
	}, 500*time.Millisecond, 50*time.Millisecond, "the later deadline decides")
	require.Equal(t, model.RunStateWaiting, mustRun(t, application, requested.ID).State)
}

// A body sent as gzip that is no gzip stream is refused 400 once the push holds the repository,
// before receive-pack starts (B117).
func TestABodyThatIsNoGzipStreamIsRefused(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	status, _ := postBody(t, application, requested, strings.NewReader("0000 no gzip"), "gzip")
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, model.RunStateWaiting, mustRun(t, application, requested.ID).State)
}

// A stale deadline's end leaves a run that moved on alone: queued or running, never cancelled
// (B62, B66).
func TestAStaleDeadlineLeavesAQueuedOrRunningRunAlone(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{})
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("", started))
	running := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	_, err := application.Runs.ExpireWaiting(t.Context(), running, model.SummaryNotTaken, nil)
	require.ErrorIs(t, err, model.ErrConflict)
	require.NotErrorIs(t, err, service.ErrDeadlineMoved)
	_, err = application.Runs.ExpireUnderMaintenance(t.Context(), running, time.Now())
	require.ErrorIs(t, err, model.ErrConflict)
	require.Equal(t, model.RunStateRunning, mustRun(t, application, running).State)

	queued := requestRef(t, application, commit) // one slot: it waits queued behind the running one
	require.Equal(t, model.RunStateQueued, mustRun(t, application, queued).State)
	_, err = application.Runs.ExpireWaiting(t.Context(), queued, model.SummaryNotTaken, nil)
	require.ErrorIs(t, err, model.ErrConflict)
	require.Equal(t, model.RunStateQueued, mustRun(t, application, queued).State)
}
