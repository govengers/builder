package service_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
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

// At the production ratio of count timeout to recovery window (20 s to 30 s, here 4 s to 6 s) a
// push's count that never returns is a count out of time: the run ends errored with B92's
// summary, never waiting for its deadline and never "no push received" (review of PR #30). The
// count starts at once, so its own timeout (4 s) ends it, not the window's 5.4 s; a count the window
// cuts first is TestACountTheWindowCutsIsCountedLater's.
func TestACountTheTakingsWindowEndsIsACountOutOfTime(t *testing.T) {
	t.Parallel()
	trees := &heldTrees{walking: make(chan struct{}, 2), released: make(chan struct{})}
	defer close(trees.released)
	application := testapplication.NewWithExecution(t, postgres, counting(trees, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: 4 * time.Second, RecoveryTimeout: 6 * time.Second,
	}))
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
	require.True(t, strings.HasPrefix(ended.Summary, model.ErrNotCounted.Error()+": not within "), ended.Summary)
	require.NotEqual(t, model.SummaryNoPush, ended.Summary)
}

// pacedTrees holds the first walks (the counts that take every slot) until release, whatever
// their own timeout says, so the slots stay taken until then; every later walk takes delay.
type pacedTrees struct {
	*git.Repositories
	walks   atomic.Int32
	held    int32
	release chan struct{}
	delay   time.Duration
}

// releaseAfter ends the held walks after delay, and at the test's end at the latest: a held walk
// waits for nothing else.
func (p *pacedTrees) releaseAfter(t *testing.T, delay time.Duration) {
	var once sync.Once
	release := func() { once.Do(func() { close(p.release) }) }
	timer := time.AfterFunc(delay, release)
	t.Cleanup(func() {
		timer.Stop()
		release()
	})
}

func (p *pacedTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	if p.walks.Add(1) <= p.held {
		<-p.release
		return p.Repositories.Walk(ctx, project, revision, bounds)
	}
	timer := time.NewTimer(p.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return p.Repositories.Walk(ctx, project, revision, bounds)
	case <-ctx.Done():
		return model.TreeTotals{}, ctx.Err()
	}
}

// At the production ratio (count timeout 20 s, recovery window 30 s; here 6 s and 9 s) a push's
// wait for a free count and its count that fit the window less the keep's reserve (a tenth) are
// taken: 2.5 s of waiting and a 4.5 s count end queued, within the 8.1 s the count may use and the
// count's own 6 s (review of PR #30: a third kept back cut this count).
func TestACountThatFitsTheTakingsWindowIsTaken(t *testing.T) {
	t.Parallel()
	trees := &pacedTrees{held: service.CountsAtOnce, release: make(chan struct{}), delay: 4500 * time.Millisecond}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		CountTimeout: 6 * time.Second, RecoveryTimeout: 9 * time.Second,
		Trees: func(remote *git.Repositories) service.Trees {
			trees.Repositories = remote
			return trees
		},
	})
	projectID, _ := project(t, application)
	for index := range service.CountsAtOnce {
		requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
	}
	require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 10*time.Second, time.Millisecond, "every count held")
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")
	trees.releaseAfter(t, 2500*time.Millisecond)

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	application.Events.AwaitFields(t, map[string]string{"git.push": "accepted", "run.id": requested.ID.String()})
	taken, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.NotEqual(t, model.RunStateWaiting, taken.State)
	require.Empty(t, taken.Summary, "counted, not errored")
	require.NotNil(t, taken.TreeTotals)
}

// A push's count that gets its slot late is cut by the taking's window before its own timeout:
// that is the server's load, not the tree's size, so the push is kept and counted later with its
// whole timeout (B92). Production ratio, count timeout 6 s, window 9 s (8.1 s for the count): the
// slots are busy until 6.5 s, the count needs 5 s, so the window cuts it after 1.6 s plus the time
// the push took to reach its taking, and the later intake counts it within its 6 s (review of
// PR #30).
func TestACountTheWindowCutsIsCountedLater(t *testing.T) {
	t.Parallel()
	trees := &pacedTrees{held: service.CountsAtOnce, release: make(chan struct{}), delay: 5 * time.Second}
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		CountTimeout: 6 * time.Second, RecoveryTimeout: 9 * time.Second,
		Trees: func(remote *git.Repositories) service.Trees {
			trees.Repositories = remote
			return trees
		},
	})
	projectID, _ := project(t, application)
	for index := range service.CountsAtOnce {
		requestWaiting(t, application, newCommit(t, application, projectID, strconv.Itoa(index)))
	}
	require.Eventually(t, func() bool { return trees.walks.Load() == service.CountsAtOnce }, 10*time.Second, time.Millisecond, "every count held")
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("pushed.go", "package pushed\n")
	trees.releaseAfter(t, 6500*time.Millisecond)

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
	<-trees.began
	waited := make(chan error, 1)
	go func() {
		_, err := application.Execution.Intake.Reconcile(t.Context(), waiting)
		waited <- err
	}()
	require.Eventually(t, func() bool { return application.Runs.CountWaiters(projectID, tree) == 1 }, 10*time.Second, time.Millisecond,
		"the second run waits for the leader's count")

	trees.cut <- fmt.Errorf("%w: %w: not within 1s", model.ErrNotCounted, service.ErrCountCut)
	require.NoError(t, <-led)
	require.NoError(t, <-waited)
	cut, err := application.Runs.ByID(t.Context(), leading.ID)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, cut.Verdict, "the leader's count was cut")
	taken, err := application.Runs.ByID(t.Context(), waiting.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, taken.State, "the waiter counted again, never errored by the leader's cut")
	require.NotNil(t, taken.TreeTotals)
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
		require.Equal(t, deadline, <-trees.deadlines, "count %d", index)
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
	require.True(t, taken)
	ended, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State, "never left waiting")
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.True(t, strings.HasPrefix(ended.Summary, model.ErrNotCounted.Error()+": "), ended.Summary)
}

// The intake of a run whose push landed but was never taken (Reconcile, at its deadline or the
// next start) keeps nothing for later, so its count may use its caller's whole window: with 2 s
// left of it, less than the keep's reserve of a 30 s window, the run is still taken (review of
// PR #30).
func TestReconcileCountsWithinItsCallersWholeWindow(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	taken, err := application.Execution.Intake.Reconcile(ctx, *waiting)
	require.NoError(t, err)
	require.True(t, taken)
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
	require.NoError(t, <-stopped)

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
}

func (s *scriptedTrees) Walk(ctx context.Context, project uuid.UUID, revision string, bounds model.TreeBounds) (model.TreeTotals, error) {
	walk := s.walks.Add(1)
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
	trees := &scriptedTrees{held: service.CountsAtOnce, instant: true}
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{
		Idle: true, CountTimeout: 300 * time.Millisecond,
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

// keepingWindow is the recovery window of the tests that keep a push for a later count: its tenth,
// the keep's reserve, leaves a busy test runner room for the keep's ref reads and transaction.
const keepingWindow = 5 * time.Second

// A push whose count finds no free count within its taking has landed all the same: it answers
// taken, keeps its snapshot, and its run is counted as soon as a count is free, never "no push
// received" (review of W8c, B66, B92).
func TestALandedPushWaitsForAFreeCount(t *testing.T) {
	t.Parallel()
	trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{RecoveryTimeout: keepingWindow, CountTimeout: heldCountTimeout}))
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
	application.Events.AwaitFields(t, map[string]string{"git.push": "waiting for a count", "run.id": requested.ID.String()})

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

// failingKeeps is a remote whose keep of a push without a base never succeeds.
type failingKeeps struct{ *git.Repositories }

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
	const window = 2 * time.Second
	trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
	defer close(trees.release)
	application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{
		RecoveryTimeout: window,
		IntakeRemote:    func(remote *git.Repositories) service.Remote { return failingKeeps{Repositories: remote} },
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

	began := time.Now()
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	took := time.Since(began)
	require.NoError(t, err, "receive-pack reported the ref: %s", output)
	request := application.Events.AwaitFields(t, map[string]string{"name": "http.request", "run.id": requested.ID.String(), "request.path": "/git/builder.git/git-receive-pack"})
	require.Contains(t, request["error"], "could not be accepted", "the count found no free count and the keep failed until the window ended")
	require.Less(t, took, window+time.Second, "count wait and keep share one window, not one each")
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

			require.Error(t, <-led, "the leader's own end")
			require.NoError(t, <-waited)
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
	require.False(t, taken)
	late, err := application.Runs.ByID(t.Context(), kept.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, late.State)
}

// A landed push kept for a later count is forgotten once its run leaves `waiting`, whichever way:
// cancelled by its user while it waits, or queued by a retried push (review of W8c).
func TestAKeptPushIsForgottenOnceItsRunLeavesWaiting(t *testing.T) {
	t.Parallel()
	t.Run("cancelled while it waits", func(t *testing.T) {
		t.Parallel()
		trees := &scriptedTrees{held: service.CountsAtOnce, release: make(chan struct{})}
		defer close(trees.release)
		application := testapplication.NewWithExecution(t, postgres, scripted(trees, testapplication.ExecutionOptions{RecoveryTimeout: keepingWindow, CountTimeout: heldCountTimeout}))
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
		require.True(t, taken)
		require.Zero(t, application.Execution.Intake.WaitingCounts())
	})
}

// flakySnapshots is the git remote whose next snapshot read fails, as a moment's trouble would.
type flakySnapshots struct {
	*git.Repositories
	fail *atomic.Bool
}

func (f flakySnapshots) Snapshot(ctx context.Context, project, run uuid.UUID) (model.Snapshot, error) {
	if f.fail.CompareAndSwap(true, false) {
		return model.Snapshot{}, errors.New("git for-each-ref: a moment's trouble")
	}
	return f.Repositories.Snapshot(ctx, project, run)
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
		IntakeRemote: func(remote *git.Repositories) service.Remote { return flakySnapshots{Repositories: remote, fail: fail} },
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
	require.False(t, taken)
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
	<-trees.walking // the reconciliation counts, runs into the count's timeout and refuses the run
	awaitLockWaiter(t, holder)

	stop()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the stop waited for the row lock")
	}
}

// awaitLockWaiter waits until a session of the test's database waits for a row lock.
func awaitLockWaiter(t *testing.T, observer *pgx.Conn) {
	t.Helper()
	for {
		var waiting bool
		require.NoError(t, observer.QueryRow(t.Context(), `SELECT EXISTS (SELECT FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting))
		if waiting {
			return
		}
		select {
		case <-t.Context().Done():
			t.Fatal("nothing waits for the lock")
		case <-time.After(10 * time.Millisecond): //nolint:forbidigo // the database has no event for a lock wait
		}
	}
}
