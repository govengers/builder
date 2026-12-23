package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The tests of this file take the record down for the dispatcher's or the executor's reads and
// show what becomes of the run: a transient failure is tried again in one retry round per
// backoff, coalesced and in queued order, and the run moves on once the record answers; a
// permanent one is reported once and waits for the next resynchronisation (B66, B71).

// scriptedFeed is a change feed the test drives: Run calls listening (the reconciliation is done
// then), resyncs once, then reports every change sent on changes and resyncs at every value on
// resyncs until ctx ends.
type scriptedFeed struct {
	listening func()
	changes   chan livewire.Change
	resyncs   chan struct{}
}

func (f scriptedFeed) Run(ctx context.Context, onChange func(livewire.Change), onResync func()) error {
	if f.listening != nil {
		f.listening()
	}
	onResync()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case change := <-f.changes:
			onChange(change)
		case <-f.resyncs:
			onResync()
		}
	}
}

// changed is the change of a run as the feed reports it.
func changed(run uuid.UUID) livewire.Change {
	return livewire.Change{Table: "runs", Operation: livewire.ChangeUpdate, ID: run.String()}
}

// dispatching is what a test's dispatcher runs on; nil Executions is the application's.
type dispatching struct {
	runs       *service.RunService
	executions *service.ExecutionService
	feed       livewire.ChangeFeed
	afterFunc  func(time.Duration, func()) func() bool
	agents     service.Agents
	observers  []service.RunObserver
	leadership service.Leadership
}

// newDispatcher builds a one-slot dispatcher of the idle application.
func newDispatcher(t *testing.T, application *testapplication.Application, with dispatching) (*service.Dispatcher, *prometheus.Registry) {
	t.Helper()
	executions := with.executions
	if executions == nil {
		executions = application.Execution.Executions
	}
	registry := prometheus.NewRegistry()
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: with.runs, IntakeService: application.Execution.Intake, ExecutionService: executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		ChangeFeed: with.feed, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: registry,
		AfterFunc: with.afterFunc, Agents: with.agents, Observers: with.observers, Leadership: with.leadership,
	})
	require.NoError(t, err)
	return dispatcher, registry
}

// runDispatcher runs the dispatcher until the test ends.
func runDispatcher(t *testing.T, dispatcher *service.Dispatcher) {
	t.Helper()
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))
	})
}

// timers is an AfterFunc that hands every timer's work to the test instead of a clock.
func timers() (func(time.Duration, func()) func() bool, chan func()) {
	armed := make(chan func(), 16)
	return func(_ time.Duration, work func()) func() bool {
		armed <- work
		return func() bool { return false }
	}, armed
}

// refusingExecutions is an executor of the application whose reads go through runs.
func refusingExecutions(t *testing.T, application *testapplication.Application, runs *service.RunService) *service.ExecutionService {
	t.Helper()
	executions, err := service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: runs, Remote: application.Execution.Remote, Sandboxes: application.Execution.Sandboxes,
		Logs: application.Execution.Logs, DataDirectory: application.Execution.DataDirectory, ExecutionPolicy: application.Execution.Policy,
		Emitter: application.Events, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	return executions
}

// counted is the value of the counter name in registry.
func counted(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}
	t.Fatalf("no metric %s", name)
	return 0
}

func TestAResyncWhoseReadFailedIsTriedAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	afterFunc, armed := timers()
	// The record goes down after the reconciliation, before the feed's first resync reads.
	dispatcher, _ := newDispatcher(t, application, dispatching{
		runs: refusing.Service, afterFunc: afterFunc, feed: scriptedFeed{listening: func() { refusing.Refuse.Store(true) }},
	})
	runDispatcher(t, dispatcher)

	retry := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed") // the resync failed: one retry round is armed, nothing is tried in place
	refusing.Refuse.Store(false)
	retry()
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict, "the queued run the failed resync left executes")
}

func TestAChangeWhoseReadFailedIsReadAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	refusing := application.NewRefusingRuns(t)
	changes := make(chan livewire.Change)
	afterFunc, armed := timers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, afterFunc: afterFunc, feed: scriptedFeed{changes: changes}})
	runDispatcher(t, dispatcher)
	application.Events.Await(t, "name", "run.resync")
	run := requestRef(t, application, commit)

	refusing.Refuse.Store(true)
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes")
	retry := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
	refusing.Refuse.Store(false)
	retry()
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict, "the queued run whose change was not read executes")
}

// A run whose reads keep failing is kept once, for one retry round at a time: no goroutine or
// timer per failure, however long the record is down (CON-007).
func TestFailedReadsOfOneRunWaitForOneRetryRoundAtATime(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	refusing := application.NewRefusingRuns(t)
	changes := make(chan livewire.Change)
	afterFunc, armed := timers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, afterFunc: afterFunc, feed: scriptedFeed{changes: changes}})
	runDispatcher(t, dispatcher)
	application.Events.Await(t, "name", "run.resync")
	run := requestRef(t, application, commit)

	refusing.Refuse.Store(true)
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes")
	retry := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes") // changed again while it waits: kept once, no second round
	for range 3 {
		retry() // the round reads it again, and fails again: the next round is armed
		retry = testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
		require.Empty(t, armed, "one round at a time")
	}
	refusing.Refuse.Store(false)
	retry()
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict)
}

// Past maximumUnread runs, the runs kept for another read become one resynchronisation, which
// reads every open run once the record answers.
func TestTooManyFailedReadsBecomeOneResynchronisation(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	refusing := application.NewRefusingRuns(t)
	changes := make(chan livewire.Change)
	afterFunc, armed := timers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, afterFunc: afterFunc, feed: scriptedFeed{changes: changes}})
	dispatcher.KeepUnread(1)
	runDispatcher(t, dispatcher)
	application.Events.Await(t, "name", "run.resync")
	older, younger := requestRef(t, application, commit), requestRef(t, application, commit)

	refusing.Refuse.Store(true)
	testapplication.Send(t, changes, changed(older), testapplication.AwaitDeadline, "changes")
	retry := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
	testapplication.Send(t, changes, changed(younger), testapplication.AwaitDeadline, "changes") // a second run kept is one too many
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": younger.String(), "outcome": "failure"})
	refusing.Refuse.Store(false)
	retry()
	application.Events.AwaitFields(t, map[string]string{"name": "run.resync", "runs.open": "2"})
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, older).Verdict)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, younger).Verdict)
}

// Runs whose reads failed come back in one round, ordered: the older one gets the one slot first
// (B71).
func TestRunsWhoseReadsFailedAreOfferedInQueuedOrder(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	refusing := application.NewRefusingRuns(t)
	changes := make(chan livewire.Change)
	afterFunc, armed := timers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, afterFunc: afterFunc, feed: scriptedFeed{changes: changes}})
	runDispatcher(t, dispatcher)
	application.Events.Await(t, "name", "run.resync")
	older, younger := requestRef(t, application, commit), requestRef(t, application, commit)

	refusing.Refuse.Store(true)
	testapplication.Send(t, changes, changed(younger), testapplication.AwaitDeadline, "changes")
	retry := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
	testapplication.Send(t, changes, changed(older), testapplication.AwaitDeadline, "changes")
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": older.String(), "outcome": "failure"})
	refusing.Refuse.Store(false)
	retry()
	awaitExecution(t, application, younger)
	executed := application.Events.Matching("name", "run.execute")
	require.Len(t, executed, 2)
	require.Equal(t, older.String(), executed[0]["run"].(map[string]any)["id"], "the older run had the slot first")
}

// A read of the open runs that fails for good is reported (the event, a metric, readiness) and,
// as the Agents stay held without it, tried again: the server recovers by itself (B139).
func TestAReadOfTheOpenRunsThatFailedForGoodIsReportedAndTriedAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	afterFunc, armed := timers()
	dispatcher, registry := newDispatcher(t, application, dispatching{
		runs: refusing.Service, afterFunc: afterFunc, feed: scriptedFeed{listening: func() {
			refusing.Pass.Store(1) // the limits; the reads of the split runs due and of the open runs fail
			refusing.Break.Store(true)
		}},
	})
	runDispatcher(t, dispatcher)

	application.Events.AwaitFields(t, map[string]string{"name": "run.resync", "outcome": "failure", "read.permanent": "true"})
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports it")
	require.InDelta(t, 1, counted(t, registry, "runs_dispatch_read_failures_total"), 0)
	retry := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
	require.EqualValues(t, 2, refusing.Failures.Load(), "the reads of the split runs due and of the open runs, reported once")
	queued, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State, "the run stays queued")

	refusing.Break.Store(false)
	retry()
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict, "the retry offers it")
	require.NoError(t, dispatcher.Ready(t.Context()))
}

// A change whose read failed for good is reported until the same run is read again: its next
// change ends the report, without a resynchronisation.
func TestAChangeWhoseReadFailedForGoodIsReportedUntilTheRunIsReadAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	changes := make(chan livewire.Change)
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, feed: scriptedFeed{changes: changes}})
	runDispatcher(t, dispatcher)
	application.Events.AwaitFields(t, map[string]string{"name": "run.resync", "outcome": "success"})

	refusing.Break.Store(true)
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes")
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": run.String(), "outcome": "failure", "read.permanent": "true"})
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports it")

	refusing.Break.Store(false)
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes")
	require.Eventually(t, func() bool { return dispatcher.Ready(t.Context()) == nil }, 10*time.Second, 10*time.Millisecond,
		"the run's next read ends the report")
}

// An execution whose read fails holds its slot while it tries again; a cancel meanwhile ends it
// and frees the slot for the next run, though the record still refuses (B62, B71).
func TestACancelFreesTheSlotOfAnExecutionWhoseReadFails(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	first, second := requestRef(t, application, commit), requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	refusing.Refuse.Store(true) // only the executor's reads: the dispatcher reads the record as it is
	changes := make(chan livewire.Change)
	dispatcher, _ := newDispatcher(t, application, dispatching{
		runs: application.Runs, executions: refusingExecutions(t, application, refusing.Service), feed: scriptedFeed{changes: changes},
	})
	runDispatcher(t, dispatcher)

	testapplication.Receive(t, refusing.Refused, testapplication.AwaitDeadline, "refusing.Refused") // the first run has the slot; its read fails
	require.Eventually(t, func() bool {
		executing, waiting := dispatcher.Counts()
		return executing == 1 && waiting == 1
	}, 10*time.Second, 10*time.Millisecond, "the failing read holds the slot, the second run waits for it")

	_, err := application.Runs.Cancel(asAdmin(t, application), first)
	require.NoError(t, err)
	testapplication.Send(t, changes, changed(first), testapplication.AwaitDeadline, "changes")
	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": first.String(), "run.skipped": "no longer queued", "run.state": "cancelled"})
	refusing.Refuse.Store(false)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, second).Verdict, "the second run had the slot")
}

// An execution whose read fails for good frees its slot at once, reports it and leaves the run
// queued for the next resynchronisation; only a read of that run ends the report, not another's.
func TestAnExecutionWhoseReadFailedForGoodLeavesTheRunQueued(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run, other := requestRef(t, application, commit), requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	executions := refusingExecutions(t, application, refusing.Service)
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, executions: executions, feed: scriptedFeed{}})

	refusing.Break.Store(true)
	executions.Execute(t.Context(), run)
	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String(), "outcome": "failure", "read.permanent": "true"})
	require.EqualValues(t, 1, refusing.Failures.Load(), "not tried again")
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports it")
	queued, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)

	refusing.Break.Store(false)
	executions.Execute(t.Context(), other)
	require.Error(t, dispatcher.Ready(t.Context()), "another run's read leaves the failed run unread")
	executions.Execute(t.Context(), run)
	require.NoError(t, dispatcher.Ready(t.Context()), "a read of the run that succeeds ends the report")
}

// A run whose execution read failed for good and that ends meanwhile is no longer reported.
func TestAnExecutionsReadFailedForGoodIsForgottenWhenItsRunEnds(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	refusing.Break.Store(true) // only the executor's reads: the dispatcher reads the record as it is
	changes := make(chan livewire.Change)
	dispatcher, _ := newDispatcher(t, application, dispatching{
		runs: application.Runs, executions: refusingExecutions(t, application, refusing.Service), feed: scriptedFeed{changes: changes},
	})
	runDispatcher(t, dispatcher)

	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String(), "outcome": "failure", "read.permanent": "true"})
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports it")
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes")
	require.Eventually(t, func() bool { return dispatcher.Ready(t.Context()) == nil }, 10*time.Second, 10*time.Millisecond,
		"the run ended: nothing waits for it")
}

// A run whose execution read failed for good and that ended while the feed missed its change is
// read by the next resynchronisation, which ends the report.
func TestAResyncReadsARunWhoseExecutionReadFailedForGood(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	refusing.Break.Store(true) // only the executor's reads: the dispatcher reads the record as it is
	resyncs := make(chan struct{})
	dispatcher, _ := newDispatcher(t, application, dispatching{
		runs: application.Runs, executions: refusingExecutions(t, application, refusing.Service), feed: scriptedFeed{resyncs: resyncs},
	})
	runDispatcher(t, dispatcher)

	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String(), "outcome": "failure", "read.permanent": "true"})
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports it")
	refusing.Break.Store(false)
	_, err := application.Runs.Cancel(asAdmin(t, application), run) // the feed reports no change
	require.NoError(t, err)
	testapplication.Send(t, resyncs, struct{}{}, testapplication.AwaitDeadline, "resyncs")
	require.Eventually(t, func() bool { return dispatcher.Ready(t.Context()) == nil }, 10*time.Second, 10*time.Millisecond,
		"the resync read the ended run")
}

// A run that ended and whose change read failed for good is read by the next clean
// resynchronisation, which ends its report: no later change of it may ever come.
func TestAResyncEndsTheReportOfAnEndedRunWhoseChangeReadFailedForGood(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	refusing := application.NewRefusingRuns(t)
	changes, resyncs := make(chan livewire.Change), make(chan struct{})
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, feed: scriptedFeed{changes: changes, resyncs: resyncs}})
	runDispatcher(t, dispatcher)
	application.Events.AwaitFields(t, map[string]string{"name": "run.resync", "outcome": "success"})

	refusing.Break.Store(true)
	testapplication.Send(t, changes, changed(run), testapplication.AwaitDeadline, "changes")
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": run.String(), "outcome": "failure", "read.permanent": "true"})
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports it")

	refusing.Break.Store(false)
	testapplication.Send(t, resyncs, struct{}{}, testapplication.AwaitDeadline, "resyncs")
	require.Eventually(t, func() bool { return dispatcher.Ready(t.Context()) == nil }, 10*time.Second, 10*time.Millisecond,
		"the clean resync read the ended run")
}

// A watched run whose read fails for good in a resynchronisation is reported, though the same
// resynchronisation read the open runs.
func TestAWatchedRunWhoseReadFailedForGoodInAResyncIsReported(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	// Cancelled, so it is not among the open runs: only the watched read reads it.
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	follower, err := application.Execution.Logs.Follow(run)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, follower.Close()) })
	refusing := application.NewRefusingRuns(t)
	dispatcher, registry := newDispatcher(t, application, dispatching{
		runs: refusing.Service, feed: scriptedFeed{listening: func() {
			refusing.Pass.Store(3) // the limits, the split runs due and the open runs; the watched run's read fails
			refusing.Break.Store(true)
		}},
	})
	runDispatcher(t, dispatcher)

	application.Events.AwaitFields(t, map[string]string{"name": "run.resync", "outcome": "success"})
	require.InDelta(t, 1, counted(t, registry, "runs_dispatch_read_failures_total"), 0)
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports the watched run's failure")
}

func TestAnExecutionWhoseReadFailedReadsAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	executions := refusingExecutions(t, application, refusing.Service)

	refusing.Refuse.Store(true)
	executed := make(chan struct{})
	go func() {
		defer close(executed)
		executions.Execute(t.Context(), run)
	}()
	testapplication.Receive(t, refusing.Refused, testapplication.AwaitDeadline, "refusing.Refused")
	refusing.Refuse.Store(false)
	testapplication.Receive(t, executed, testapplication.AwaitDeadline, "executed")
	finished, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, finished.State, "the execution read the run again and ran it")
	require.Equal(t, model.VerdictGreen, finished.Verdict)
}

func TestADeadlineWhoseWriteFailedIsWrittenOnceTheRecordAnswers(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	refusing := application.NewRefusingRuns(t)
	afterFunc, armed := timers()
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: refusing.Service, afterFunc: afterFunc, feed: scriptedFeed{}})
	runDispatcher(t, dispatcher)
	expire := testapplication.Receive(t, armed, testapplication.AwaitDeadline, "armed")
	application.Events.Await(t, "name", "run.resync") // the dispatcher reads nothing more on its own

	refusing.Refuse.Store(true)
	expire() // the deadline is due; its write to the record is refused
	testapplication.Receive(t, refusing.Refused, testapplication.AwaitDeadline, "refusing.Refused")
	refusing.Refuse.Store(false)
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": model.SummaryNoPush})
	cancelled, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State)
	require.Equal(t, model.SummaryNoPush, cancelled.Summary)
}
