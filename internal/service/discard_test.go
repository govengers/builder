package service_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// failingDiscards is a remote whose drop of a run's refs fails: the record holds the run's end,
// its refs stay for the retention (B75).
type failingDiscards struct{ *git.Repositories }

func (failingDiscards) Discard(context.Context, uuid.UUID, uuid.UUID) error {
	return errors.New("git update-ref: a lasting trouble")
}

// discardingNothing configures an application whose count of a tree runs into its timeout (the
// walk holds until released) and whose drop of the ended run's refs fails.
func discardingNothing(trees *scriptedTrees, options testapplication.ExecutionOptions) testapplication.ExecutionOptions {
	options.IntakeRemote = func(remote *git.Repositories) service.Remote { return failingDiscards{remote} }
	return scripted(trees, options)
}

// requireDegradedDrop says the run ended errored, its count out of time, and the failed drop of
// its refs is on the event, degraded, not the intake's error.
func requireDegradedDrop(t *testing.T, application *testapplication.Application, run uuid.UUID, event map[string]any) {
	t.Helper()
	ended, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Contains(t, ended.Summary, model.ErrNotCounted.Error())
	require.Equal(t, true, event["degraded"], "the drop's failure is degraded: %v", event)
	require.Contains(t, event["run"].(map[string]any)["discard_error"], "a lasting trouble")
	require.NotContains(t, event["run"].(map[string]any), "reconcile_error", "the intake decided the run")
}

// A deadline whose takeover ended the run (its count out of time) says so and tries nothing
// again, though the drop of the run's refs failed: the run is decided (B66, B92).
func TestADeadlineWhoseTakeoverEndedTheRunTriesNothingAgain(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	trees := &scriptedTrees{held: 1, release: make(chan struct{})}
	defer close(trees.release)
	application := testapplication.NewWithExecution(t, postgres, discardingNothing(trees, testapplication.ExecutionOptions{
		AfterFunc: timer.AfterFunc, RecoveryTimeout: 5 * time.Second, KeepReserve: 100 * time.Millisecond, CountTimeout: heldCountTimeout,
	}))
	projectID, _ := project(t, application)
	requested := requestPushed(t, application)
	awaitArmed(t, timer)
	pushDirectly(t, application, projectID, requested.RefName) // landed, never taken: the deadline takes it

	timer.fireAll()
	expired := application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String()})

	label := expired["run"].(map[string]any)["expire"].(string)
	require.True(t, strings.HasPrefix(label, "its intake ended the run ("+model.ErrNotCounted.Error()), label)
	require.Zero(t, counterValue(t, application, "builder_runs_expiry_retries_total"), "no next try armed")
	requireDegradedDrop(t, application, requested.ID, expired)
}

// The intake of a run with ref that ended the run (its count out of time) takes one attempt,
// though the drop of its refs failed: the run is decided, nothing is tried again (B92).
func TestARefRunsIntakeThatEndedTheRunTakesOneAttempt(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: 1, release: make(chan struct{})}
	defer close(trees.release)
	application := testapplication.NewWithExecution(t, postgres, discardingNothing(trees, testapplication.ExecutionOptions{
		CountTimeout: 200 * time.Millisecond,
	}))
	_, commit := project(t, application)
	run := requestRefRun(t, application, commit)

	intake := application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": run.String()})

	require.Equal(t, "decided", intake["run"].(map[string]any)["intake"])
	require.NotContains(t, intake["run"].(map[string]any), "intake_attempts", "one attempt")
	ended, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Contains(t, ended.Summary, model.ErrNotCounted.Error())
	require.Equal(t, true, intake["degraded"], "the drop's failure is degraded: %v", intake)
}

// A push whose count ran out of time ends its run errored and answers the push decided, though
// the drop of the run's refs failed: no failed push for a run the record ended (B92).
func TestAPushWhoseCountRanOutEndsItsRunThoughItsRefsStay(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: 1, release: make(chan struct{})}
	defer close(trees.release)
	application := testapplication.NewWithExecution(t, postgres, discardingNothing(trees, testapplication.ExecutionOptions{
		CountTimeout: 200 * time.Millisecond,
	}))
	project(t, application)
	requested := requestPushed(t, application)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)

	require.NoError(t, err, output)
	pushed := application.Events.AwaitFields(t, map[string]string{"name": "http.request", "run.id": requested.ID.String(), "request.path": "/git/builder.git/git-receive-pack"})
	require.Equal(t, string(model.RunStateFinished), pushed["run"].(map[string]any)["state"], "decided: %v", pushed)
	requireDegradedDrop(t, application, requested.ID, pushed)
}

// The start's reconciliation counts a waiting run whose intake ended it (its count out of time)
// as ended: no deadline armed, no failure of the start, though the drop of its refs failed (B66).
func TestAStartsReconciliationCountsAnEndedRunAsEnded(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: 1, release: make(chan struct{})}
	defer close(trees.release)
	options := testapplication.LeadingOptions{
		URL: maintained.Database(t), Events: &testapplication.Events{}, Installation: uuid.New(),
		Execution: testapplication.ExecutionOptions{AfterFunc: neverFires, DataDirectory: t.TempDir()},
	}
	first := testapplication.NewLeading(t, options)
	projectID, _ := project(t, first)
	requested := requestPushed(t, first)
	pushDirectly(t, first, projectID, requested.RefName)
	first.Stop() // the server ends before it took the push

	options.Events = &testapplication.Events{}
	options.Execution = discardingNothing(trees, testapplication.ExecutionOptions{AfterFunc: neverFires, DataDirectory: options.Execution.DataDirectory, CountTimeout: 200 * time.Millisecond})
	restarted := testapplication.NewLeading(t, options)

	reconciled := restarted.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile"})
	require.Equal(t, "success", reconciled["outcome"], "the start did not fail: %v", reconciled)
	dropped, _ := reconciled["run"].(map[string]any)
	require.Contains(t, dropped["discard_error"], "run "+requested.ID.String()+": git update-ref: a lasting trouble", "degraded by the drop alone, naming its run: %v", reconciled)
	require.Equal(t, 1, reconciled["reconcile"].(map[string]any)["waiting_ended"])
	require.Equal(t, 0, reconciled["reconcile"].(map[string]any)["waiting_queued"])
	ended, err := restarted.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
}
