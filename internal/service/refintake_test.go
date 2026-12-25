package service_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// heldCountTimeout is the count timeout of a test that holds counts until it releases them: far
// beyond any test, so a slow runner never frees a held count by its timeout.
const heldCountTimeout = time.Hour

// heldTrees count with the git remote but hold every walk until released or until its context
// ends, and signal each walk they hold.
type heldTrees struct {
	*git.Repositories
	walking  chan struct{}
	released chan struct{}
}

// began tells walking that a count began; a test that no longer reads it never blocks the count
// beyond the count's own context.
func (h *heldTrees) began(ctx context.Context) {
	select {
	case h.walking <- struct{}{}:
	case <-ctx.Done():
	}
}

func (h *heldTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	h.began(ctx)
	select {
	case <-h.released:
		return h.Repositories.Walk(ctx, project, revision, bounds)
	case <-ctx.Done():
		return model.TreeTotals{}, ctx.Err()
	}
}

func (h *heldTrees) Difference(ctx context.Context, project uuid.UUID, base, tree string, bounds model.TreeBounds) (model.TreeTotals, error) {
	h.began(ctx)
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
	application := testapplication.NewWithExecution(t, postgres, counting(trees, testapplication.ExecutionOptions{CountTimeout: heldCountTimeout}))
	projectID, _ := project(t, application)
	client := application.Client(t, testapplication.AdminKey)
	commits := make([]string, requests) // a tree each, so each is a count of its own
	for index := range commits {
		commits[index] = newCommit(t, application, projectID, strconv.Itoa(index))
	}

	requested := make(chan uuid.UUID, requests)
	var all sync.WaitGroup
	for _, commit := range commits {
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
		testapplication.Receive(t, trees.walking, testapplication.AwaitDeadline, "trees.walking")
	}
	select {
	case <-trees.walking:
		t.Fatalf("more than %d counts at once", service.CountsAtOnce)
	case <-time.After(noEventWait): //nolint:forbidigo // no event says that a count waits for a free one
	}
	require.Eventually(t, func() bool { return application.Pool.Stat().AcquiredConns() == 0 }, 5*time.Second, 10*time.Millisecond,
		"the held counts and those waiting for a free count hold no connection")
	require.Zero(t, idleInTransaction(t, application), "and no transaction")
	_, err := client.GetRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err, "the pool serves the next request")

	close(trees.released)
	for range requests {
		run := testapplication.Receive(t, requested, testapplication.AwaitDeadline, "requested")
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

// A push's count that never returns ends at its own timeout, a count out of time: the run ends
// errored with B92's summary, never waiting for its deadline and never "no push received"
// (review of PR #30). The 2 s timeout ends well inside the default 30 s window's 27 s for the
// count, so a slow runner cannot turn it into a cut by the window (TestACountTheWindowCutsIsCountedLater).
func TestACountThatNeverReturnsEndsAtItsOwnTimeout(t *testing.T) {
	t.Parallel()
	trees := &windowTrees{holdFirst: true, deadline: make(chan time.Time, 1)}
	application := testapplication.NewWithExecution(t, postgres, windowed(trees, testapplication.ExecutionOptions{Idle: true, CountTimeout: 2 * time.Second}))
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	ended, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State, "never left waiting")
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.ErrNotCounted.Error()+": not within 2s", ended.Summary)
}

// windowTrees scripts the count of a push: its first walk hands over its context's deadline (the
// time the count may use) and, with holdFirst, waits for that context's end; every other walk
// walks at once.
type windowTrees struct {
	*git.Repositories
	walks     atomic.Int32
	holdFirst bool
	deadline  chan time.Time // buffered 1: the first walk's deadline
}

func (w *windowTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	if w.walks.Add(1) == 1 {
		deadline, _ := ctx.Deadline()
		w.deadline <- deadline
		if w.holdFirst {
			<-ctx.Done()
			return model.TreeTotals{}, ctx.Err()
		}
	}
	return w.Repositories.Walk(ctx, project, revision, bounds)
}

func windowed(trees *windowTrees, options testapplication.ExecutionOptions) testapplication.ExecutionOptions {
	options.Trees = func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}
	return options
}

// The intake service built with the default options keeps 6 s of its 30 s window for the keep,
// and leaves its count 24 s (B92): the floor where it takes effect.
func TestTheDefaultIntakeKeepsSixSecondsForTheKeep(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	intake := application.Execution.Intake
	require.Equal(t, 30*time.Second, intake.RecoveryTimeout())
	require.Equal(t, 6*time.Second, intake.KeepReserve())
	require.Equal(t, 24*time.Second, intake.RecoveryTimeout()-intake.KeepReserve(), "the count's part of the window")
}

// A push's count may use its taking's window less the keep's reserve, 6 s of the default 30 s
// (review of PR #30: a third kept back cut counts that fit). With the default window the count's
// context ends no earlier than 24 s after the push began; with a third kept back it ended 20 s
// after the taking began. The count's own timeout is set far beyond, so the window alone bounds it.
func TestACountThatFitsTheTakingsWindowIsTaken(t *testing.T) {
	t.Parallel()
	trees := &windowTrees{deadline: make(chan time.Time, 1)}
	application := testapplication.NewWithExecution(t, postgres, windowed(trees, testapplication.ExecutionOptions{Idle: true, CountTimeout: heldCountTimeout}))
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")

	began := time.Now()
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	counted := testapplication.Receive(t, trees.deadline, testapplication.AwaitDeadline, "trees.deadline")
	window := service.DefaultRecoveryTimeout
	until := began.Add(window - service.DefaultKeepReserve(window))
	require.False(t, counted.Before(until), "the count may use the window less the keep's reserve, until %s, not %s", until, counted)
	taken, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, taken.State)
	require.NotNil(t, taken.TreeTotals)
}

// A push's count that the taking's window cuts before its own timeout (one that got its slot
// late, on a busy server) is no count out of time: the push is kept and counted later with its
// whole timeout (B92). The count holds until the window cuts it; the later intake's count walks
// at once (review of PR #30). The count has the window's first second, the keep the rest.
func TestACountTheWindowCutsIsCountedLater(t *testing.T) {
	t.Parallel()
	trees := &windowTrees{holdFirst: true, deadline: make(chan time.Time, 1)}
	application := testapplication.NewWithExecution(t, postgres, windowed(trees, testapplication.ExecutionOptions{
		CountTimeout: heldCountTimeout, RecoveryTimeout: time.Minute, KeepReserve: time.Minute - time.Second,
	}))
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	application.Events.AwaitFields(t, map[string]string{"git.push": "waiting for a count", "run.id": requested.ID.String()})
	application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": requested.ID.String()})
	taken, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.NotEqual(t, model.RunStateWaiting, taken.State)
	require.Empty(t, taken.Summary, "counted later, never errored for the server's load")
	require.NotNil(t, taken.TreeTotals)
}

// cutTrees scripts the counts of one tree: the first walk says it began and answers what cut
// says; every later walk walks.
type cutTrees struct {
	*git.Repositories
	walks atomic.Int32
	began chan struct{}
	cut   chan error
}

func (c *cutTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	if c.walks.Add(1) == 1 {
		c.began <- struct{}{}
		return model.TreeTotals{}, <-c.cut
	}
	return c.Repositories.Walk(ctx, project, revision, bounds)
}

func newCutTrees() *cutTrees {
	return &cutTrees{began: make(chan struct{}, 1), cut: make(chan error, 1)}
}

func cutting(trees *cutTrees, options testapplication.ExecutionOptions) testapplication.ExecutionOptions {
	options.Trees = func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}
	return options
}

// A count its caller's deadline cut (ErrCountCut) is that caller's time, never another run's
// answer: the run that led it ends errored, but a run waiting for the same tree's count counts
// again and is taken (B92; review of PR #22, Codex: a rounded deadline cut a count while its
// caller still lived, and the cut was shared). The leader's count here answers such a cut while
// its caller lives.
func TestACountItsCallersDeadlineCutIsNotAnotherRunsAnswer(t *testing.T) {
	t.Parallel()
	trees := newCutTrees()
	application := testapplication.NewWithExecution(t, postgres, cutting(trees, testapplication.ExecutionOptions{Idle: true, CountTimeout: heldCountTimeout}))
	projectID, commit := project(t, application)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)
	leading, waiting := requestWaiting(t, application, commit), requestWaiting(t, application, commit)
	led := make(chan error, 1)
	go func() {
		_, err := application.Execution.Intake.Reconcile(t.Context(), leading)
		led <- err
	}()
	testapplication.Receive(t, trees.began, testapplication.AwaitDeadline, "trees.began")
	waited := make(chan error, 1)
	go func() {
		_, err := application.Execution.Intake.Reconcile(t.Context(), waiting)
		waited <- err
	}()
	require.Eventually(t, func() bool { return application.Runs.CountWaiters(projectID, tree) == 1 }, 10*time.Second, time.Millisecond,
		"the second run waits for the leader's count")

	trees.cut <- fmt.Errorf("%w: %w: not within 1s", model.ErrNotCounted, service.ErrCountCut)
	require.NoError(t, testapplication.Receive(t, led, testapplication.AwaitDeadline, "led"))
	require.NoError(t, testapplication.Receive(t, waited, testapplication.AwaitDeadline, "waited"))
	cut, err := application.Runs.ByID(t.Context(), leading.ID)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, cut.Verdict, "the leader's count was cut")
	taken, err := application.Runs.ByID(t.Context(), waiting.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, taken.State, "the waiter counted again, never errored by the leader's cut")
	require.NotNil(t, taken.TreeTotals)
}

// hungTrees answers no walk before its context ends, which the walk brings about.
type hungTrees struct {
	*git.Repositories
	runOut func()
}

func (h hungTrees) Walk(ctx context.Context, _ uuid.UUID, _ string, _ model.TreeBounds) (model.TreeTotals, error) {
	h.runOut()
	<-ctx.Done()
	return model.TreeTotals{}, ctx.Err()
}

// outOfTime is a context that ends as a bound without a deadline does, when the test says so.
type outOfTime struct {
	context.Context //nolint:containedctx // it is a context
	done            chan struct{}
}

func (o outOfTime) Done() <-chan struct{} { return o.done }

// String names what it wraps, by which the watch over unbounded statements knows the bound.
func (o outOfTime) String() string { return fmt.Sprintf("%T", o.Context) }

func (o outOfTime) Err() error {
	select {
	case <-o.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// A count cut by a bound its caller has without a deadline ran out of the caller's time, not of
// its own: the run says how long it had, never the count's timeout, which did not pass.
func TestACountCutByItsCallersBoundDoesNotNameTheCountsTimeout(t *testing.T) {
	t.Parallel()
	done := make(chan struct{})
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: heldCountTimeout,
		Trees: func(remote *git.Repositories) service.Trees {
			return hungTrees{remote, sync.OnceFunc(func() { close(done) })}
		},
	})
	_, commit := project(t, application)
	waiting := requestWaiting(t, application, commit)
	_, err := application.Execution.Intake.Reconcile(outOfTime{context.WithoutCancel(t.Context()), done}, waiting)

	require.NoError(t, err)
	ended, err := application.Runs.ByID(t.Context(), waiting.ID)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Contains(t, ended.Summary, "not within")
	require.NotContains(t, ended.Summary, heldCountTimeout.String())
}

// deadlineTrees answers every walk at once, with no files, and hands over its context's deadline.
type deadlineTrees struct {
	*git.Repositories
	deadlines chan time.Time
}

func (d *deadlineTrees) Walk(ctx context.Context, _ uuid.UUID, _ string, _ model.TreeBounds) (model.TreeTotals, error) {
	deadline, _ := ctx.Deadline()
	d.deadlines <- deadline
	return model.TreeTotals{}, nil
}

// A count ends exactly at its caller's deadline when that comes before its own timeout: its
// context's deadline is the caller's, never a rounded one that could end it while the caller
// still lives (review of PR #22, Codex). Ten counts with deadlines spread over a millisecond, so
// rounding to milliseconds would move most of them.
func TestACountEndsExactlyAtItsCallersDeadline(t *testing.T) {
	t.Parallel()
	trees := &deadlineTrees{deadlines: make(chan time.Time, 1)}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: heldCountTimeout,
		Trees: func(remote *git.Repositories) service.Trees {
			trees.Repositories = remote
			return trees
		},
	})
	projectID, _ := project(t, application)
	for index := range 10 {
		waiting := requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
		deadline := time.Now().Add(time.Minute + time.Duration(index)*100*time.Microsecond)
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		_, err := application.Execution.Intake.Reconcile(ctx, waiting)
		cancel()
		require.NoError(t, err)
		require.Equal(t, deadline, testapplication.Receive(t, trees.deadlines, testapplication.AwaitDeadline, "trees.deadlines"), "count %d", index)
	}
}

// The intake at a run's deadline or the next start keeps nothing for later: a count that its
// caller's deadline ends before the count's own timeout is a count out of time there, the run
// errored with B92's summary, never left waiting (review of PR #30).
func TestReconcileErrorsARunWhoseCountItsDeadlineEnds(t *testing.T) {
	t.Parallel()
	trees := &heldTrees{walking: make(chan struct{}, 2), released: make(chan struct{})}
	defer close(trees.released)
	application := testapplication.NewWithExecution(t, postgres, counting(trees, testapplication.ExecutionOptions{Idle: true}))
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second) // far below the 20 s count timeout
	defer cancel()
	taken, err := application.Execution.Intake.Reconcile(ctx, *waiting)
	require.NoError(t, err)
	require.True(t, taken.Decided())
	ended, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State, "never left waiting")
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.True(t, strings.HasPrefix(ended.Summary, model.ErrNotCounted.Error()+": "), ended.Summary)
}

// The intake of a run whose push landed but was never taken (Reconcile, at its deadline or the
// next start) keeps nothing for later, so its count may use its caller's whole window: the count's
// context ends at the caller's own deadline, not the keep's reserve (3 s of the default window)
// before it (review of PR #30). The count answers at once, so no wall-clock budget is at stake.
func TestReconcileCountsWithinItsCallersWholeWindow(t *testing.T) {
	t.Parallel()
	trees := &deadlineTrees{deadlines: make(chan time.Time, 1)}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: heldCountTimeout,
		Trees: func(remote *git.Repositories) service.Trees {
			trees.Repositories = remote
			return trees
		},
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)

	deadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	taken, err := application.Execution.Intake.Reconcile(ctx, *waiting)
	require.NoError(t, err)
	require.True(t, taken.Decided())
	require.Equal(t, deadline, testapplication.Receive(t, trees.deadlines, testapplication.AwaitDeadline, "trees.deadlines"), "the count's context ends at the caller's deadline, no reserve kept")
	queued, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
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
	// The reconciliation and the first resync may both start its intake; one decides, the other
	// finds it under way.
	application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": requested.ID.String(), "run.intake": "decided"})
	stop()
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))

	taken, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.NotEqual(t, model.RunStateWaiting, taken.State)
	require.NotNil(t, taken.QueuedAt, "its intake queued it")
	require.NotNil(t, taken.TreeTotals)
}

// scriptedTrees count with the git remote, counting the walks: the first held walks wait for
// their context's end, and the first failing walks fail as a moment's trouble of git would.
type scriptedTrees struct {
	*git.Repositories
	walks   atomic.Int32
	held    int32
	failing int32
	// release, when set, ends the held walks, which then walk; else they wait for their end.
	release chan struct{}
	// instant answers every walk that is neither held nor failing with one file at once.
	instant bool
	// heldFail makes a held walk fail once released; heldPanic makes it panic.
	heldFail, heldPanic bool
	// deadlines, when set, gets the deadline of each walk as it begins.
	deadlines chan time.Time
}

func (s *scriptedTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	walk := s.walks.Add(1)
	if s.deadlines != nil {
		deadline, _ := ctx.Deadline()
		s.deadlines <- deadline
	}
	switch {
	case walk <= s.held:
		select {
		case <-s.release:
		case <-ctx.Done():
			return model.TreeTotals{}, ctx.Err()
		}
		if s.heldPanic {
			panic("a count's own bug")
		}
		if s.heldFail {
			return model.TreeTotals{}, errors.New("git cat-file: the leader's own trouble")
		}
	case walk <= s.held+s.failing:
		return model.TreeTotals{}, errors.New("git cat-file: a moment's trouble")
	case s.instant:
		return model.TreeTotals{Files: 1, Bytes: 1}, nil
	}
	return s.Repositories.Walk(ctx, project, revision, bounds)
}

func scripted(trees *scriptedTrees, options testapplication.ExecutionOptions) testapplication.ExecutionOptions {
	options.Trees = func(remote *git.Repositories) service.Trees {
		trees.Repositories = remote
		return trees
	}
	return options
}

// requestWaiting requests a run of commit and answers it waiting for its intake.
func requestWaiting(t *testing.T, application *testapplication.Application, commit string) model.Run {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	return *waiting
}

// The wait for a free count is no part of a count's time: behind counts of other runs that run
// into their timeout, a run's own count still gets its whole time (review of W8c).
func TestTheWaitForAFreeCountTakesNothingOfACountsTime(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: service.CountsAtOnce, instant: true, deadlines: make(chan time.Time, service.CountsAtOnce+1)}
	const countTimeout = 10 * time.Second
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: countTimeout,
	}))
	projectID, _ := project(t, application)
	runs := make([]model.Run, service.CountsAtOnce+1)
	for index := range runs {
		runs[index] = requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
	}
	var intakes sync.WaitGroup
	for _, run := range runs[:service.CountsAtOnce] {
		intakes.Go(func() { _, _ = application.Execution.Intake.Reconcile(t.Context(), run) })
	}
	require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 5*time.Second, time.Millisecond)

	_, err := application.Execution.Intake.Reconcile(t.Context(), runs[service.CountsAtOnce])
	intakes.Wait()

	require.NoError(t, err)
	last, err := application.Runs.ByID(t.Context(), runs[service.CountsAtOnce].ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, last.State, "counted in its own time, once a count was free")
	// A count was free once a held one had run out, at its deadline: the last count, begun after
	// that, has its whole timeout from then on.
	deadlines := make([]time.Time, service.CountsAtOnce+1)
	for index := range deadlines {
		deadlines[index] = testapplication.Receive(t, trees.deadlines, testapplication.AwaitDeadline, "trees.deadlines")
	}
	first := slices.MinFunc(deadlines[:service.CountsAtOnce], time.Time.Compare)
	require.False(t, deadlines[service.CountsAtOnce].Before(first.Add(countTimeout)), "the wait took of the count's time")
	for _, run := range runs[:service.CountsAtOnce] {
		held, err := application.Runs.ByID(t.Context(), run.ID)
		require.NoError(t, err)
		require.Contains(t, held.Summary, model.ErrNotCounted.Error(), "the held counts ran into their own timeout")
	}
}

// Equal trees have equal totals: a run whose tree a run counted already is not counted again.
func TestATreeCountedOnceIsNotCountedAgain(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{}
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{Idle: true}))
	_, commit := project(t, application)
	first := application.AwaitIntake(t, requestWaiting(t, application, commit).ID)
	second := application.AwaitIntake(t, requestWaiting(t, application, commit).ID)
	require.Equal(t, model.RunStateQueued, second.State)
	require.Equal(t, first.TreeTotals, second.TreeTotals)
	require.Equal(t, int32(1), trees.walks.Load(), "the second run takes the first one's totals")
}

// An intake of a run with ref that fails for a moment is tried again soon, not left to the run's
// deadline ten minutes later (review of W8c).
func TestAnIntakeThatFailsForAMomentIsTriedAgain(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{failing: 1}
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{}))
	_, commit := project(t, application)
	run := requestWaiting(t, application, commit)
	event := application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": run.ID.String()})
	require.InDelta(t, 2, event["run"].(map[string]any)["intake_attempts"], 0, "taken at its second attempt")
	taken, err := application.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.NotEqual(t, model.RunStateWaiting, taken.State)
	require.NotNil(t, taken.TreeTotals)
}

// newCommit writes a commit of a tree of its own (main.go holding content) into the project's
// repository and answers it.
func newCommit(t *testing.T, application *testapplication.Application, project uuid.UUID, content string) string {
	t.Helper()
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", content)
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(project), commit+":refs/bases/"+commit)
	return commit
}

// Concurrent counts of one tree are one count: the others wait for it and take its answer
// (review of W8c).
func TestConcurrentCountsOfOneTreeAreOneCount(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: 1, release: make(chan struct{})}
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{Idle: true, CountTimeout: heldCountTimeout}))
	projectID, commit := project(t, application)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)
	runs := []model.Run{requestWaiting(t, application, commit), requestWaiting(t, application, commit), requestWaiting(t, application, commit)}
	var intakes sync.WaitGroup
	for _, run := range runs {
		intakes.Go(func() { _, _ = application.Execution.Intake.Reconcile(t.Context(), run) })
	}
	require.Eventually(t, func() bool { return application.Runs.CountWaiters(projectID, tree) == len(runs)-1 }, 10*time.Second, time.Millisecond,
		"two wait for the one count")
	close(trees.release)
	intakes.Wait()

	require.Equal(t, int32(1), trees.walks.Load(), "one walk for the three runs")
	for _, run := range runs {
		queued, err := application.Runs.ByID(t.Context(), run.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateQueued, queued.State)
		require.Equal(t, &model.TreeTotals{Files: 1, Bytes: int64(len("package main\n"))}, queued.TreeTotals)
	}
}

// keepingWindow and keepingReserve are the recovery window of the tests that keep a push for a
// later count and the part of it kept for the keep: the wait for a free count gives up after 1 s,
// and the keep's ref reads and transaction have 29 s; 5 s ran out on a loaded runner.
const (
	keepingWindow  = 30 * time.Second
	keepingReserve = 29 * time.Second
)

// A push whose count finds no free count within its taking has landed all the same: it answers
// taken, keeps its snapshot, and its run is counted as soon as a count is free, never "no push
// received" (review of W8c, B66, B92).
func TestALandedPushWaitsForAFreeCount(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{RecoveryTimeout: keepingWindow, KeepReserve: keepingReserve, CountTimeout: heldCountTimeout}))
	projectID, _ := project(t, application)
	for index := range service.CountsAtOnce {
		requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
	}
	require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 10*time.Second, time.Millisecond, "every count held")

	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, "the push landed, so it answers taken: %s", output)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, waiting.State, "no count was free")
	_, err = application.Execution.Remote.Snapshot(t.Context(), projectID, requested.ID)
	require.NoError(t, err, "its snapshot is kept")
	kept := application.Events.AwaitFields(t, map[string]string{"git.push": "waiting for a count", "run.id": requested.ID.String()})
	keeping := kept["git"].(map[string]any)
	require.Equal(t, keepingReserve, keeping["keep_reserve"], "the keep's reserve, as configured (B92; the JSON emitter writes it in ms)")
	took, measured := keeping["keep_duration"].(time.Duration)
	require.True(t, measured, "the keep's duration: %v", keeping)
	require.Positive(t, took)
	require.Less(t, took, keepingReserve, "within its reserve")

	close(trees.release)
	application.Events.AwaitFields(t, map[string]string{"name": "run.intake", "run.id": requested.ID.String()})
	taken, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.NotEqual(t, model.RunStateWaiting, taken.State, "counted once a count was free")
	require.NotNil(t, taken.TreeTotals)
	var advertised strings.Builder
	require.NoError(t, application.Execution.Remote.Advertise(t.Context(), projectID, &advertised))
	require.Contains(t, advertised.String(), "refs/bases/"+requested.ID.String(), "its base is written with its count")
	require.NotNil(t, taken.Stages.PackBytes, "the push's stages waited with it (B8)")
	sizes := metricFamily(t, application.Execution.Metrics, "builder_git_push_bytes").GetMetric()[0].GetHistogram()
	require.Equal(t, uint64(1), sizes.GetSampleCount(), "its size is recorded once, when its intake took it")
	require.InDelta(t, float64(*taken.Stages.PackBytes), sizes.GetSampleSum(), 0)
}

// failingKeeps is a remote whose keep of a push without a base never succeeds; it hands over the
// deadline of every read of a pushed snapshot (the taking's and the keep's). Only the first read
// runs git: the keep's answers the same snapshot at once, so the keep reaches its failing accept
// within its reserve however slow git is on a busy runner.
type failingKeeps struct {
	*git.Repositories
	deadlines chan time.Time
	read      *sync.Map // run id to its snapshot as git read it first
}

func (f failingKeeps) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	deadline, _ := ctx.Deadline()
	select {
	case f.deadlines <- deadline:
	default: // the test reads the first two
	}
	if snapshot, found := f.read.Load(run); found {
		return snapshot.(model.Snapshot), nil //nolint:forcetypeassert // the map holds snapshots only
	}
	snapshot, err := f.Repositories.Snapshot(ctx, project, run)
	if err == nil {
		f.read.Store(run, snapshot)
	}
	return snapshot, err
}

func (f failingKeeps) Accept(ctx context.Context, project, run uuid.UUID, snapshot model.Snapshot, base bool) error {
	if !base {
		return errors.New("git update-ref: a lasting trouble")
	}
	return f.Repositories.Accept(ctx, project, run, snapshot, base)
}

// After receive-pack's report the server cannot send a keepalive, so a push's taking, its wait for
// a free count and the keep of a push that found none together, stays within one recovery window:
// the CLI's stall rule (below 1 B/s for 60 s in a row, docs/cli.md) lies above it (review of PR #30).
func TestTheSilentTailOfAPushStaysWithinOneRecoveryWindow(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
	defer close(trees.release)
	deadlines := make(chan time.Time, 8)
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{
		RecoveryTimeout: 10 * time.Second, KeepReserve: 9 * time.Second, CountTimeout: heldCountTimeout,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return failingKeeps{Repositories: remote, deadlines: deadlines, read: &sync.Map{}}
		},
	}))
	projectID, _ := project(t, application)
	for index := range service.CountsAtOnce {
		requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
	}
	require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 10*time.Second, time.Millisecond, "every count held")
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.Error(t, err, "receive-pack reported the ref, and the push was not taken: %s", output)
	request := application.Events.AwaitFields(t, map[string]string{"name": "http.request", "run.id": requested.ID.String(), "request.path": "/git/builder.git/git-receive-pack"})
	require.Contains(t, request["error"], "could not be accepted", "the count found no free count and the keep failed until the window ended: %v", request)
	taking, keeping := testapplication.Receive(t, deadlines, testapplication.AwaitDeadline, "deadlines"), testapplication.Receive(t, deadlines, testapplication.AwaitDeadline, "deadlines")
	require.False(t, taking.IsZero())
	require.Equal(t, taking, keeping, "the taking and the keep share one window, not one each")
}

// A count of a tree that ends with an error of its own (not the tree's answer) or a panic is no
// answer for the runs that waited for it: they count themselves, and the panic leaves no count of
// the tree behind that later counts would wait for (review of W8c).
func TestOnlyATreesOwnAnswerIsShared(t *testing.T) {
	t.Parallel()
	for name, trees := range map[string]*scriptedTrees{
		"an error": {held: 1, release: make(chan struct{}), heldFail: true},
		"a panic":  {held: 1, release: make(chan struct{}), heldPanic: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{Idle: true, CountTimeout: heldCountTimeout}))
			projectID, commit := project(t, application)
			tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
			require.NoError(t, err)
			leading, waiting := requestWaiting(t, application, commit), requestWaiting(t, application, commit)
			led := make(chan error, 1)
			go func() {
				_, err := application.Execution.Intake.Reconcile(t.Context(), leading)
				led <- err
			}()
			require.Eventually(t, func() bool { return trees.walks.Load() == 1 }, 10*time.Second, time.Millisecond)
			waited := make(chan error, 1)
			go func() {
				_, err := application.Execution.Intake.Reconcile(t.Context(), waiting)
				waited <- err
			}()
			require.Eventually(t, func() bool { return application.Runs.CountWaiters(projectID, tree) == 1 }, 10*time.Second, time.Millisecond)
			close(trees.release)

			require.Error(t, testapplication.Receive(t, led, testapplication.AwaitDeadline, "led"), "the leader's own end")
			require.NoError(t, testapplication.Receive(t, waited, testapplication.AwaitDeadline, "waited"))
			queued, err := application.Runs.ByID(t.Context(), waiting.ID)
			require.NoError(t, err)
			require.Equal(t, model.RunStateQueued, queued.State, "the waiter counted itself")
			require.Equal(t, int32(2), trees.walks.Load())
			require.Zero(t, application.Runs.CountWaiters(projectID, tree), "no count of the tree is left behind")
		})
	}
}

// A landed push that waits for a free count is held to its push duration like any push (B66):
// overdue by a hair once kept, it is refused, its run cancelled and its refs dropped; kept in
// time, the later intake holds it to the same bound (review of W8c).
func TestALandedPushThatWaitsForACountKeepsItsPushDuration(t *testing.T) {
	t.Parallel()
	var offset atomic.Int64
	clock := func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, Now: clock})
	projectID, _ := project(t, application)
	landed := func() (model.Run, service.Push) {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		caller := testapplication.NewCheckout(t)
		caller.Write("main.go", "package main\n")
		caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
		run, err := application.Runs.ByID(t.Context(), requested.ID)
		require.NoError(t, err)
		return *run, service.Push{Project: projectID, Run: run.ID, Deadline: clock().Add(time.Hour)}
	}

	overdue, push := landed()
	push.Began = clock().Add(-service.PushDuration - time.Millisecond)
	require.ErrorIs(t, application.Execution.Intake.KeepForCount(t.Context(), push), model.ErrConflict, "overdue by a hair")
	cancelled, err := application.Runs.ByID(t.Context(), overdue.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State)
	_, err = application.Execution.Remote.Snapshot(t.Context(), projectID, overdue.ID)
	require.ErrorIs(t, err, model.ErrNotFound, "its refs are dropped")

	kept, push := landed()
	push.Began = clock()
	require.NoError(t, application.Execution.Intake.KeepForCount(t.Context(), push), "in time")
	offset.Store(int64(service.PushDuration + time.Millisecond)) // the count waits past the push's duration
	taken, err := application.Execution.Intake.Reconcile(t.Context(), kept)
	require.ErrorIs(t, err, model.ErrConflict, "the later intake holds it to the same bound")
	require.False(t, taken.Decided())
	late, err := application.Runs.ByID(t.Context(), kept.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, late.State)
}

// slowSnapshots is the git remote whose first snapshot read ends only after the count's part of
// its window, its deadline less reserve, as a loaded host's git would: the read decides it by the
// deadline, not by a delay a loaded runner may outlast.
type slowSnapshots struct {
	*git.Repositories
	reserve time.Duration
	slow    *atomic.Bool
}

func (s slowSnapshots) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	if s.slow.CompareAndSwap(true, false) {
		deadline, bounded := ctx.Deadline()
		if !bounded {
			return model.Snapshot{}, errors.New("the read of a push has no window")
		}
		time.Sleep(time.Until(deadline.Add(-s.reserve)) + 100*time.Millisecond) //nolint:forbidigo // past the count's part of the window
	}
	return s.Repositories.Snapshot(ctx, project, run)
}

// A push whose taking spent the count's part of its window before the count began (a slow read
// of its snapshot on a loaded host) is kept for a later count like one that found no free count,
// never failed: the window's end, not the push, cut its count (B92). Before, the count's first
// read of the record ran on the spent window, failed, and the push was neither taken nor kept.
func TestAPushWhoseCountWindowRanOutBeforeItsCountIsKept(t *testing.T) {
	t.Parallel()
	slow := &atomic.Bool{}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		RecoveryTimeout: keepingWindow, KeepReserve: keepingReserve,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return slowSnapshots{Repositories: remote, reserve: keepingReserve, slow: slow}
		},
	})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")
	slow.Store(true)
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)

	pushed := application.Events.AwaitFields(t, map[string]string{"name": "http.request", "run.id": requested.ID.String(), "request.path": "/git/builder.git/git-receive-pack"})
	require.Equal(t, "waiting for a count", pushed["git"].(map[string]any)["push"], "kept, not failed: %v", pushed)
	require.Contains(t, pushed["git"].(map[string]any)["count_error"], "context deadline exceeded", "the cut is on the push's event (LOG-002)")
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": requested.ID.String(), "run.state": "queued"})
}

// A count that fails within its part of the window for a reason of its own (here its walk of the
// tree) still fails the push: only the window's end keeps a push for a later count (B92). The ref
// landed and the run is not taken: git hears a failure, however receive-pack itself ended.
func TestACountThatFailsWithinItsWindowFailsThePush(t *testing.T) {
	t.Parallel()
	for name, tested := range map[string]struct {
		remote func(*git.Repositories) service.Remote
		old    bool // the push comes over HTTP/1.0, where no cut shows
	}{
		"receive-pack ended well":                    {},
		"receive-pack was cut off behind its report": {remote: func(remote *git.Repositories) service.Remote { return cutBehindReport{remote} }},
		"the push comes over HTTP/1.0":               {old: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			trees := &scriptedTrees{failing: 1}
			application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{
				RecoveryTimeout: keepingWindow, KeepReserve: keepingReserve, IntakeRemote: tested.remote,
			}))
			project(t, application)
			requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
			require.NoError(t, err)
			caller := testapplication.NewCheckout(t)
			caller.Write("pushed.go", "package pushed\n")
			server := application.Server.URL
			if tested.old {
				server = asHTTP10(t, application.Server.Config.Handler)
			}
			output, err := caller.Push(server+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
			require.Error(t, err, "receive-pack reported the ref, and the push was not taken: %s", output)
			if tested.old {
				require.Contains(t, output, "the push was not taken"+model.PushAgain, "told, not cut")
			}

			pushed := application.Events.AwaitFields(t, map[string]string{"name": "http.request", "run.id": requested.ID.String(), "request.path": "/git/builder.git/git-receive-pack"})
			require.Equal(t, "failure", pushed["outcome"], "failed, not kept: %v", pushed)
			require.Contains(t, pushed["error"], "a moment's trouble")
			require.NotContains(t, pushed, "panic", "the cut is meant, and no panic of the request's")
			require.Zero(t, application.Execution.Intake.WaitingCounts(), "not kept for a later count")
		})
	}
}

// asHTTP10 serves handler as to requests of HTTP/1.0, as behind a proxy that speaks it.
func asHTTP10(t *testing.T, handler http.Handler) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		request.Proto, request.ProtoMinor = "HTTP/1.0", 0
		handler.ServeHTTP(writer, request)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// cutBehindReport is git whose receive-pack ends with an error once it reported the ref, as at a
// pause.
type cutBehindReport struct{ *git.Repositories }

func (c cutBehindReport) Receive(ctx context.Context, project, run uuid.UUID, input io.Reader, output io.Writer) error {
	return errors.Join(c.Repositories.Receive(ctx, project, run, input, output), context.Canceled)
}

// A landed push kept for a later count is forgotten once its run leaves `waiting`, whichever way:
// cancelled by its user while it waits, or queued by a retried push (review of W8c).
func TestAKeptPushIsForgottenOnceItsRunLeavesWaiting(t *testing.T) {
	t.Parallel()
	t.Run("cancelled while it waits", func(t *testing.T) {
		t.Parallel()
		trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
		defer close(trees.release)
		application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{RecoveryTimeout: keepingWindow, KeepReserve: keepingReserve, CountTimeout: heldCountTimeout}))
		projectID, _ := project(t, application)
		for index := range service.CountsAtOnce {
			requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
		}
		require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 10*time.Second, time.Millisecond)
		client := application.Client(t, testapplication.AdminKey)
		requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		caller := testapplication.NewCheckout(t)
		caller.Write("pushed.go", "package pushed\n")
		output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
		require.NoError(t, err, output)
		require.Equal(t, 1, application.Execution.Intake.WaitingCounts(), "kept for a later count")

		_, err = client.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: requested.ID}, nil)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return application.Execution.Intake.WaitingCounts() == 0 }, 10*time.Second, time.Millisecond,
			"forgotten once the run is cancelled")
	})
	t.Run("queued by a retried push", func(t *testing.T) {
		t.Parallel()
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
		projectID, _ := project(t, application)
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		caller := testapplication.NewCheckout(t)
		caller.Write("pushed.go", "package pushed\n")
		snapshot := caller.Snapshot()
		caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), snapshot+":"+requested.RefName)
		require.NoError(t, application.Execution.Intake.KeepForCount(t.Context(), service.Push{
			Project: projectID, Run: requested.ID, Deadline: time.Now().Add(time.Hour), Began: time.Now(),
		}))
		require.Equal(t, 1, application.Execution.Intake.WaitingCounts())

		// the hook refuses a second ref, and the take of the retry finds the kept snapshot
		output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, snapshot+":"+requested.RefName)
		require.Error(t, err, "a run takes one push: %s", output)

		queued, err := application.Runs.ByID(t.Context(), requested.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateQueued, queued.State, "the retry's take queued it")
		require.Zero(t, application.Execution.Intake.WaitingCounts(), "and its kept push is forgotten")
	})
	t.Run("queued by its later intake", func(t *testing.T) {
		t.Parallel()
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
		projectID, _ := project(t, application)
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		caller := testapplication.NewCheckout(t)
		caller.Write("pushed.go", "package pushed\n")
		caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
		require.NoError(t, application.Execution.Intake.KeepForCount(t.Context(), service.Push{
			Project: projectID, Run: requested.ID, Deadline: time.Now().Add(time.Hour), Began: time.Now(),
		}))
		waiting, err := application.Runs.ByID(t.Context(), requested.ID)
		require.NoError(t, err)
		taken, err := application.Execution.Intake.Reconcile(t.Context(), *waiting)
		require.NoError(t, err)
		require.True(t, taken.Decided())
		require.Zero(t, application.Execution.Intake.WaitingCounts())
	})
}

// troubledRemote is the git remote whose snapshot reads and commit lookups fail while fail is set,
// as a moment's trouble would: the next one only, unless lasting.
type troubledRemote struct {
	*git.Repositories
	fail    *atomic.Bool
	lasting bool
}

// failing answers whether this read fails, clearing fail unless the trouble lasts.
func (r troubledRemote) failing() bool {
	if r.lasting {
		return r.fail.Load()
	}
	return r.fail.CompareAndSwap(true, false)
}

func (r troubledRemote) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	if r.failing() {
		return model.Snapshot{}, errors.New("git for-each-ref: a moment's trouble")
	}
	return r.Repositories.Snapshot(ctx, project, run)
}

func (r troubledRemote) TreeOf(ctx context.Context, project uuid.UUID, commit string) (string, error) {
	if r.failing() {
		return "", errors.New("git rev-parse: a moment's trouble")
	}
	return r.Repositories.TreeOf(ctx, project, commit)
}

// A waiting run whose landed push the startup's intake fails to take (a transient failure) keeps
// its deadline: its expiry takes the push (B66). Before, the failed intake armed nothing, a gap in
// the reconciliation's invariant that every waiting run has its deadline: in production the
// initial resync arms waiting runs anyway, but this test's silent feed suppresses it, as the
// row-lock test's did, which then waited for good.
func TestAFailedIntakeAtTheStartKeepsTheRunsDeadline(t *testing.T) {
	t.Parallel()
	fail := &atomic.Bool{}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle:         true,
		IntakeRemote: func(remote *git.Repositories) service.Remote { return troubledRemote{Repositories: remote, fail: fail} },
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	pushDirectly(t, application, projectID, requested.RefName) // landed, never taken: the idle server
	fail.Store(true)                                           // the startup's intake fails once
	timer := newClock(t)
	restarted, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers,
		Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{}, Emitter: application.Events,
		Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(), AfterFunc: timer.AfterFunc,
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- restarted.Run(ctx) }()
	defer func() {
		stop()
		require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "the dispatcher's end"))
	}()
	reconciled := application.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile"})
	require.Contains(t, fmt.Sprint(reconciled["reconcile"]), "a moment's trouble", "the intake failed")

	select {
	case <-timer.armed:
	case <-time.After(30 * time.Second):
		t.Fatal("the failed intake armed no deadline")
	}
	timer.fireAll()
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": "its push had arrived; queued"})
	queued, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
}

// A landed push whose takeover at the deadline fails for a moment (under load, a wait for the
// repository's gate that ran out) leaves its run waiting and is taken by the next try: a pushed
// run is never cancelled "no push received" while its push may have landed (B66, B92).
func TestATakeoverThatFailsForAMomentAtTheDeadlineIsTriedAgain(t *testing.T) {
	t.Parallel()
	fail := &atomic.Bool{}
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		AfterFunc:    timer.AfterFunc,
		IntakeRemote: func(remote *git.Repositories) service.Remote { return troubledRemote{Repositories: remote, fail: fail} },
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	pushDirectly(t, application, projectID, requested.RefName) // landed, never taken: no client's push
	fail.Store(true)                                           // the deadline's takeover fails once

	timer.fireAll()
	tried := application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String()})
	require.Equal(t, "its intake failed for a moment; tried again", tried["run"].(map[string]any)["expire"])
	require.Contains(t, fmt.Sprint(tried["run"].(map[string]any)["reconcile_error"]), "a moment's trouble")
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateWaiting, waiting.State, "the failure ended nothing")
	select {
	case delay := <-timer.armed:
		require.Positive(t, delay, "the next try waits a backoff")
	case <-time.After(30 * time.Second):
		t.Fatal("the failed takeover armed no next try")
	}

	timer.fireUnfired()
	taken := application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": "its push had arrived; queued"})
	require.EqualValues(t, 2, taken["run"].(map[string]any)["expire_attempt"])
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": requested.ID.String(), "run.state": "queued"})
	require.Empty(t, application.Events.Matching("run.expire", model.SummaryNoPush), "never no push received")
}

// A takeover at the deadline that keeps failing is tried again, each try counted, until an hour
// past the deadline, and then ends the run as not taken: a pushed run "the push could not be
// taken", never "no push received"; a run with ref "its commit could not be taken" (B66, B92).
func TestATakeoverThatKeepsFailingEndsTheRunAnHourPastItsDeadline(t *testing.T) {
	t.Parallel()
	for name, summary := range map[string]string{"pushed": model.SummaryNotAccepted, "with ref": model.SummaryNotTaken} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fail := &atomic.Bool{}
			timer := newClock(t)
			var offset atomic.Int64
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
				AfterFunc:     timer.AfterFunc,
				DispatcherNow: func() time.Time { return time.Now().Add(time.Duration(offset.Load())) },
				IntakeRemote: func(remote *git.Repositories) service.Remote {
					return troubledRemote{Repositories: remote, fail: fail, lasting: true}
				},
			})
			projectID, commit := project(t, application)
			request := api.RequestRunRequest{Project: "builder", Recipe: "check"}
			if summary == model.SummaryNotTaken {
				fail.Store(true) // its intake fails from the request on
				request.Ref = &commit
			}
			requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), request, nil)
			require.NoError(t, err)
			testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
			if summary == model.SummaryNotAccepted {
				pushDirectly(t, application, projectID, requested.RefName) // landed, never taken
				fail.Store(true)
			}

			timer.fireAll()
			application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": "its intake failed for a moment; tried again"})
			require.InDelta(t, 1, counterValue(t, application, "builder_runs_expiry_retries_total"), 0)
			select {
			case <-timer.armed:
			case <-time.After(30 * time.Second):
				t.Fatal("the failed takeover armed no next try")
			}
			offset.Store(int64(10*time.Minute + time.Hour + time.Second)) // past the deadline's hour

			timer.fireUnfired()
			ended := application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": summary})
			require.Equal(t, true, ended["run"].(map[string]any)["expire_exhausted"])
			require.EqualValues(t, 2, ended["run"].(map[string]any)["expire_attempt"])
			cancelled, err := application.Runs.ByID(t.Context(), requested.ID)
			require.NoError(t, err)
			require.Equal(t, model.RunStateCancelled, cancelled.State)
			require.Equal(t, summary, cancelled.Summary)
		})
	}
}

// windowedSnapshots is the git remote whose snapshot reads a collection's window puts off until
// until (B117).
type windowedSnapshots struct {
	*git.Repositories
	until time.Time
}

func (w windowedSnapshots) Snapshot(context.Context, uuid.UUID, uuid.UUID) (model.Snapshot, error) {
	return model.Snapshot{}, &model.MaintenanceError{Until: w.until}
}

// A collection's window that puts off the startup's intake of a landed push is no failure of the
// reconciliation: the run's deadline is armed past the window's end, as its expiry would (B117).
func TestAWindowAtTheStartMovesTheRunsDeadline(t *testing.T) {
	t.Parallel()
	until := time.Now().Add(2 * time.Hour)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return windowedSnapshots{Repositories: remote, until: until}
		},
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	pushDirectly(t, application, projectID, requested.RefName) // landed, never taken: the idle server
	timer := newClock(t)
	restarted, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers,
		Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{}, Emitter: application.Events,
		Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(), AfterFunc: timer.AfterFunc,
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- restarted.Run(ctx) }()
	defer func() {
		stop()
		require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "the dispatcher's end"))
	}()
	reconciled := application.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile"})
	require.NotContains(t, reconciled, "degraded", "no failure: %v", reconciled)
	select {
	case delay := <-timer.armed:
		require.Greater(t, delay, time.Until(until), "armed past the window's end, not at the hour after the request")
	case <-time.After(30 * time.Second):
		t.Fatal("the put-off intake armed no deadline")
	}
}

// A transient failure of the later intake of a kept push keeps the push's start: the next try
// still holds the push to its duration (review of W8c, B66).
func TestATransientFailureKeepsAKeptPushsStart(t *testing.T) {
	t.Parallel()
	var offset atomic.Int64
	clock := func() time.Time { return time.Now().Add(time.Duration(offset.Load())) }
	fail := &atomic.Bool{}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, Now: clock,
		IntakeRemote: func(remote *git.Repositories) service.Remote { return troubledRemote{Repositories: remote, fail: fail} },
	})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, application.Execution.Intake.KeepForCount(t.Context(), service.Push{
		Project: projectID, Run: requested.ID, Deadline: clock().Add(time.Hour), Began: clock(),
	}))
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)

	fail.Store(true)
	_, err = application.Execution.Intake.Reconcile(t.Context(), *waiting)
	require.ErrorContains(t, err, "a moment's trouble")
	require.Equal(t, 1, application.Execution.Intake.WaitingCounts(), "the push's start is kept")

	offset.Store(int64(service.PushDuration + time.Millisecond))
	taken, err := application.Execution.Intake.Reconcile(t.Context(), *waiting)
	require.ErrorIs(t, err, model.ErrConflict, "overdue on the retry")
	require.False(t, taken.Decided())
	cancelled, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State)
	require.Zero(t, application.Execution.Intake.WaitingCounts())
}

// A reconciliation that abandons a count runs into its record's row lock: the server's stop ends
// it within its bound, never waiting for the lock (B66, B92, LAY-003).
func TestAStopEndsAReconciliationWhoseRefuseWaitsForARowLock(t *testing.T) {
	t.Parallel()
	trees := &heldTrees{walking: make(chan struct{}, 4), released: make(chan struct{})}
	application := testapplication.NewWithExecution(t, postgres, counting(trees, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: 100 * time.Millisecond,
	}))
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	pushDirectly(t, application, projectID, requested.RefName) // landed, never taken: the idle server
	holder, err := pgx.Connect(t.Context(), application.Pool.Config().ConnString())
	require.NoError(t, err)
	defer func() { _ = holder.Close(context.WithoutCancel(t.Context())) }()
	locking, err := holder.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = locking.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = locking.Exec(t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", requested.ID) // the refuse waits for it
	require.NoError(t, err)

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
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("the reconciliation: %v", application.Events.Matching("name", "startup.reconcile"))
		}
	})
	// The reconciliation counts, runs into the count's timeout and refuses the run, whose write
	// waits for the row lock. The count's timeout may end it before the walk begins (in the git
	// read of the parent before it, on a busy runner), so the test waits for the lock waiter alone.
	awaitLockWaiter(t, holder)

	stop()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the stop waited for the row lock")
	}
}

// awaitLockWaiter waits until a session of the test's database waits for a row lock; after a
// minute it fails with the sessions it saw, instead of waiting for go test's -timeout.
func awaitLockWaiter(t *testing.T, observer *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute) // the look's queries too
	defer cancel()
	for {
		var waiting bool
		err := observer.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
		if err == nil && waiting {
			return
		}
		if ctx.Err() != nil {
			// A query cut by the minute closes the connection: the sessions come through a new one.
			t.Fatalf("nothing waits for a row lock within a minute; the database's sessions:\n%s", lockSessions(t, observer.Config().ConnString()))
		}
		require.NoError(t, err)
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the database has no event for a lock wait
		}
	}
}

// lockSessions lists the sessions of the test's database for a failure, within 10 s.
func lockSessions(t *testing.T, address string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
	defer cancel()
	connection, err := pgx.Connect(ctx, address)
	if err != nil {
		return "unreadable: " + err.Error()
	}
	defer func() { _ = connection.Close(ctx) }()
	var sessions string
	if err := connection.QueryRow(ctx, `SELECT coalesce(string_agg(format('%s %s %s: %s', pid, state, wait_event_type, left(query, 80)), E'\n'), '')
		FROM pg_stat_activity WHERE datname = current_database()`).Scan(&sessions); err != nil {
		return "unreadable: " + err.Error()
	}
	return sessions
}

// The request of a run with ref writes no ref and never waits; its intake pins the commit (B75,
// B117).
func TestTheIntakeOfARunWithARefPinsItsCommit(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	projectID, commit := project(t, application)
	pinned := func(run uuid.UUID) bool {
		caller := testapplication.NewCheckout(t)
		_, err := caller.Run(nil, "-C", application.Execution.Remote.Path(projectID), "show-ref", "--verify", "--quiet", "refs/pins/"+run.String())
		return err == nil
	}
	run := requestWaiting(t, application, commit)
	require.False(t, pinned(run.ID), "the request wrote no ref")
	queued := application.AwaitIntake(t, run.ID)
	require.Equal(t, model.RunStateQueued, queued.State)
	require.True(t, pinned(run.ID), "the intake pinned its commit")
}

// A count that waits for a collection's window is no count that ran out of time: its end is
// ErrNoCount, which the intake takes again, never ErrNotCounted, which errors the run (B117).
func TestACountWaitingForAWindowIsTriedAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, CountTimeout: 100 * time.Millisecond})
	projectID, commit := project(t, application)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)
	gate, err := os.OpenFile(filepath.Join(application.Execution.Remote.Path(projectID), "builder-collection.gate"), os.O_RDWR, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, gate.Close()) }()
	require.NoError(t, syscall.Flock(int(gate.Fd()), syscall.LOCK_EX), "a window closed the gate")

	waiting, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	_, err = application.Runs.CountTree(waiting, projectID, tree)

	require.ErrorIs(t, err, service.ErrNoCount, "taken again")
	require.NotErrorIs(t, err, model.ErrNotCounted, "the count's own 100 ms never started")
}

// closeGate holds the project's gate exclusive, as a collection's window does, until the returned
// function opens it.
func closeGate(t *testing.T, application *testapplication.Application, project uuid.UUID) func() {
	t.Helper()
	gate, err := os.OpenFile(filepath.Join(application.Execution.Remote.Path(project), "builder-collection.gate"), os.O_RDWR, 0)
	require.NoError(t, err)
	require.NoError(t, syscall.Flock(int(gate.Fd()), syscall.LOCK_EX))
	var once sync.Once
	open := func() { once.Do(func() { require.NoError(t, gate.Close()) }) }
	t.Cleanup(open)
	return open
}

// A window of one project keeps no count slot: counts of its trees wait for the gate without a
// slot, and another project's count runs meanwhile (B117).
func TestAWindowOfOneProjectHoldsUpNoOtherProjectsCount(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	first, _ := project(t, application)
	created, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "other", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	second := created.ID
	treeOf := func(project uuid.UUID, content string) string {
		tree, err := application.Execution.Remote.TreeOf(t.Context(), project, newCommit(t, application, project, content))
		require.NoError(t, err)
		return tree
	}
	waitingTrees := make([]string, service.CountsAtOnce+1)
	for index := range waitingTrees {
		waitingTrees[index] = treeOf(first, strconv.Itoa(index))
	}
	other := treeOf(second, "other")
	open := closeGate(t, application, first)

	var waiting sync.WaitGroup
	for _, tree := range waitingTrees {
		waiting.Go(func() {
			counted, err := application.Runs.CountTree(t.Context(), first, tree)
			assert.NoError(t, err)
			assert.NotNil(t, counted.Totals, "counted once the window ended")
		})
	}
	require.Eventually(t, func() bool { return application.Runs.CountsWaitingForAWindow() == len(waitingTrees) }, 10*time.Second, time.Millisecond,
		"every count of the first project reached its closed gate")
	require.Zero(t, application.Runs.CountSlotsInUse(), "and none keeps a slot")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	counted, err := application.Runs.CountTree(ctx, second, other)
	require.NoError(t, err, "the other project's count got a slot during the window")
	require.NotNil(t, counted.Totals)
	open()
	waiting.Wait()
}

// A hold that fails for another reason than its context (a lock file it may not open) is no
// count to try again: it fails at once (B117).
func TestAHoldThatCannotBeTakenFailsTheCount(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root opens a file of mode 000")
	}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	projectID, commit := project(t, application)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)
	gate := filepath.Join(application.Execution.Remote.Path(projectID), "builder-collection.gate")
	require.NoError(t, os.Chmod(gate, 0))
	defer func() { require.NoError(t, os.Chmod(gate, 0o644)) }() //nolint:gosec // G302: the mode the server gives it, readable by the agent (B117)

	_, err = application.Runs.CountTree(t.Context(), projectID, tree)

	require.Error(t, err)
	require.NotErrorIs(t, err, service.ErrNoCount, "not a wait to try again")
	require.ErrorIs(t, err, fs.ErrPermission)
}

// cancellingTrees is the git remote whose resolution of a commit first cancels the run, then
// fails for a moment: a run cancelled after its pin whose intake then failed.
type cancellingTrees struct {
	*git.Repositories
	cancel func()
}

func (c cancellingTrees) TreeOf(context.Context, uuid.UUID, string) (string, error) {
	c.cancel()
	return "", errors.New("git cat-file: a moment's trouble")
}

// A run with ref cancelled after its intake pinned it keeps no pin, whichever step then failed
// (B117).
func TestARunCancelledAfterItsPinKeepsNoPin(t *testing.T) {
	t.Parallel()
	var cancel func()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true,
		IntakeRemote: func(remote *git.Repositories) service.Remote {
			return cancellingTrees{Repositories: remote, cancel: func() { cancel() }}
		},
	})
	projectID, commit := project(t, application)
	run := requestWaiting(t, application, commit)
	cancel = func() {
		_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run.ID}, nil)
		require.NoError(t, err)
	}

	_, err := application.Execution.Intake.Reconcile(t.Context(), run)

	require.ErrorContains(t, err, "a moment's trouble")
	caller := testapplication.NewCheckout(t)
	_, shown := caller.Run(nil, "-C", application.Execution.Remote.Path(projectID), "show-ref", "--verify", "--quiet", "refs/pins/"+run.ID.String())
	require.Error(t, shown, "the cancelled run's pin went")
}

// collectedTrees count with the git remote, but find the gate closed again for the first closed
// tries (TryHold), or fail every hold with failure.
type collectedTrees struct {
	*git.Repositories
	closed  atomic.Int32
	failure error
}

func (c *collectedTrees) TryHold(ctx context.Context, project uuid.UUID, kind model.HoldKind) (context.Context, func(), error) {
	if c.failure != nil {
		return nil, nil, c.failure
	}
	if c.closed.Add(-1) >= 0 {
		return nil, nil, model.ErrObjectsCollected
	}
	return c.Repositories.TryHold(ctx, project, model.HoldIntake)
}

// A gate closed again by the time a count takes its slot back sends it round once more; it counts
// once the gate stays open and gives every slot back (B117).
func TestACountGoesRoundAGateClosedAgain(t *testing.T) {
	t.Parallel()
	trees := &collectedTrees{}
	trees.closed.Store(3)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, Trees: func(remote *git.Repositories) service.Trees { trees.Repositories = remote; return trees },
	})
	projectID, commit := project(t, application)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)

	counted, err := application.Runs.CountTree(t.Context(), projectID, tree)

	require.NoError(t, err)
	require.NotNil(t, counted.Totals)
	require.Equal(t, int32(-1), trees.closed.Load(), "three closed gates, then the open one")
	require.Zero(t, application.Runs.CountSlotsInUse(), "every slot given back")
}

// A hold that fails gives its slot back: the failed counts leave every slot free for the next
// (B117).
func TestAFailedHoldGivesItsSlotBack(t *testing.T) {
	t.Parallel()
	trees := &collectedTrees{failure: fs.ErrPermission}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, Trees: func(remote *git.Repositories) service.Trees { trees.Repositories = remote; return trees },
	})
	projectID, _ := project(t, application)
	for index := range service.CountsAtOnce + 1 {
		tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, newCommit(t, application, projectID, strconv.Itoa(index)))
		require.NoError(t, err)
		_, err = application.Runs.CountTree(t.Context(), projectID, tree)
		require.ErrorIs(t, err, fs.ErrPermission, "more failed counts than slots, each failing at once")
	}
	require.Zero(t, application.Runs.CountSlotsInUse())
}
