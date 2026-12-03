package service_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// heldTrees count with the git remote but hold every walk until released or until its context
// ends, and signal each walk they hold.
type heldTrees struct {
	*git.Repositories
	walking  chan struct{}
	released chan struct{}
}

func (h *heldTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	h.walking <- struct{}{}
	select {
	case <-h.released:
		return h.Repositories.Walk(ctx, project, revision, bounds)
	case <-ctx.Done():
		return model.TreeTotals{}, ctx.Err()
	}
}

func (h *heldTrees) Difference(ctx context.Context, project uuid.UUID, base, tree string, bounds model.TreeBounds) (model.TreeTotals, error) {
	h.walking <- struct{}{}
	select {
	case <-h.released:
		return h.Repositories.Difference(ctx, project, base, tree, bounds)
	case <-ctx.Done():
		return model.TreeTotals{}, ctx.Err()
	}
}

// counting answers the test application's options with trees in place of the run service's
// counts.
func counting(trees *heldTrees, options testapplication.ExecutionOptions) testapplication.ExecutionOptions {
	options.Trees = func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}
	return options
}

// idleInTransaction counts the sessions of the test's database that hold a transaction open
// without running a statement: a request waiting inside its transaction.
func idleInTransaction(t *testing.T, application *testapplication.Application) int {
	t.Helper()
	var sessions int
	require.NoError(t, application.Pool.QueryRow(t.Context(),
		"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'").Scan(&sessions))
	return sessions
}

// Livewire opens a request's transaction before its handler runs, so a count inside the request
// held a pool connection for the whole walk and 20 requests exhausted the pool (review of W8c).
// The request only inserts the run: with every count held, many requests through the engine
// complete, and no connection and no transaction is held while their trees wait to be counted
// (B92).
func TestRequestsWithARefHoldNoConnectionWhileTheirTreesAreCounted(t *testing.T) {
	t.Parallel()
	const requests = 25
	trees := &heldTrees{walking: make(chan struct{}, requests), released: make(chan struct{})}
	application := testapplication.NewWithExecution(t, postgres, counting(trees, testapplication.ExecutionOptions{}))
	_, commit := project(t, application)
	client := application.Client(t, testapplication.AdminKey)

	requested := make(chan uuid.UUID, requests)
	var all sync.WaitGroup
	for range requests {
		all.Go(func() {
			run, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
			if err == nil && run.Run.State == api.RunStateWaiting {
				requested <- run.ID
			}
		})
	}
	all.Wait()
	require.Len(t, requested, requests, "every request answered, each run waiting for its intake, while no count could end")
	for range service.CountsAtOnce {
		<-trees.walking
	}
	select {
	case <-trees.walking:
		t.Fatalf("more than %d counts at once", service.CountsAtOnce)
	case <-time.After(200 * time.Millisecond):
	}
	require.Eventually(t, func() bool { return application.Pool.Stat().AcquiredConns() == 0 }, 5*time.Second, 10*time.Millisecond,
		"the held counts and those waiting for a free count hold no connection")
	require.Zero(t, idleInTransaction(t, application), "and no transaction")
	_, err := client.GetRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err, "the pool serves the next request")

	close(trees.released)
	for range requests {
		run := <-requested
		application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": run.String()})
		taken, err := application.Runs.ByID(t.Context(), run)
		require.NoError(t, err)
		require.NotEqual(t, model.RunStateWaiting, taken.State, "its intake queued it")
		require.NotNil(t, taken.TreeTotals)
	}
}

// A count that runs into its timeout (a slow disk) ends the run errored with a stated summary and
// drops its refs: nothing stays waiting (B92). For a pushed run and a run with ref alike.
func TestACountThatRunsOutOfTimeEndsTheRunErrored(t *testing.T) {
	t.Parallel()
	trees := &heldTrees{walking: make(chan struct{}, 2), released: make(chan struct{})}
	application := testapplication.NewWithExecution(t, postgres, counting(trees, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: 100 * time.Millisecond,
	}))
	projectID, commit := project(t, application)
	summary := model.ErrNotCounted.Error() + ": not within 100ms"

	pushed, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+pushed.RefName)
	refused := application.AwaitIntake(t, pushed.ID)
	require.Equal(t, model.RunStateFinished, refused.State)
	require.Equal(t, model.VerdictErrored, refused.Verdict)
	require.Equal(t, summary, refused.Summary)
	require.Nil(t, refused.TreeTotals)
	_, err = application.Execution.Remote.Snapshot(t.Context(), projectID, pushed.ID)
	require.ErrorIs(t, err, model.ErrNotFound, "its pushed ref is dropped")

	withRef := application.AwaitIntake(t, requestRef(t, application, commit))
	require.Equal(t, model.RunStateFinished, withRef.State)
	require.Equal(t, summary, withRef.Summary)
	require.Nil(t, withRef.QueuedAt, "never queued")
}

// A server that stopped between a request with ref and its intake leaves a waiting run: the
// next start's reconciliation takes its intake (B66, B92).
func TestAWaitingRunWithARefIsTakenAtTheNextStart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, requested.Run.State, "the idle server never took its intake")

	restarted, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers,
		Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{}, Emitter: application.Events,
		Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- restarted.Run(ctx) }()
	application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": requested.ID.String()})
	stop()
	require.NoError(t, <-stopped)

	taken, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.NotEqual(t, model.RunStateWaiting, taken.State)
	require.NotNil(t, taken.QueuedAt, "its intake queued it")
	require.NotNil(t, taken.TreeTotals)
}
