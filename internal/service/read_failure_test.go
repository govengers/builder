package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The tests of this file take the record down for one read or write of the dispatcher or the
// executor and show that the run still moves on once the record answers again: a failed read or
// write never leaves a run where it is (B66, B71).

// scriptedFeed is a change feed the test drives: Run calls listening (the reconciliation is done
// then), resyncs once and reports every change sent on changes until ctx ends.
type scriptedFeed struct {
	listening func()
	changes   chan livewire.Change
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
		}
	}
}

// runDispatcher runs a dispatcher of the idle application on runs and feed until the test ends.
func runDispatcher(t *testing.T, application *testapplication.Application, runs *service.RunService, feed livewire.ChangeFeed,
	afterFunc func(time.Duration, func()) func() bool,
) {
	t.Helper()
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: feed, Emitter: application.Events,
		Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(), AfterFunc: afterFunc,
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-stopped)
	})
}

func TestAResyncWhoseReadFailedIsTriedAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	// The record goes down after the reconciliation, before the feed's first resync reads.
	runDispatcher(t, application, refusing.Service, scriptedFeed{listening: func() { refusing.Refuse.Store(true) }}, nil)

	<-refusing.Refused
	refusing.Refuse.Store(false)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict, "the queued run the lost resync read executes")
}

func TestAChangeWhoseReadFailedIsReadAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	refusing := application.NewRefusingRuns(t)
	changes := make(chan livewire.Change)
	runDispatcher(t, application, refusing.Service, scriptedFeed{changes: changes}, nil)
	application.Events.Await(t, "name", "run.resync")
	run := requestRef(t, application, commit)

	refusing.Refuse.Store(true)
	changes <- livewire.Change{Table: "runs", Operation: livewire.ChangeInsert, ID: run.String()}
	<-refusing.Refused
	refusing.Refuse.Store(false)
	require.Equal(t, model.VerdictGreen, awaitExecution(t, application, run).Verdict, "the queued run whose change was not read executes")
}

func TestAnExecutionWhoseReadFailedHoldsItsSlotAndReadsAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	refusing := application.NewRefusingRuns(t)
	executions, err := service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: refusing.Service, Remote: application.Execution.Remote, Sandboxes: application.Execution.Sandboxes,
		Logs: application.Execution.Logs, DataDirectory: application.Execution.DataDirectory, ExecutionPolicy: application.Execution.Policy,
		Emitter:    application.Events,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)

	refusing.Refuse.Store(true)
	executed := make(chan struct{})
	go func() {
		defer close(executed)
		executions.Execute(t.Context(), run)
	}()
	<-refusing.Refused
	refusing.Refuse.Store(false)
	<-executed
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
	deadlines := make(chan func(), 1)
	armed := func(_ time.Duration, work func()) func() bool {
		deadlines <- work
		return func() bool { return false }
	}
	runDispatcher(t, application, refusing.Service, scriptedFeed{}, armed)
	expire := <-deadlines
	application.Events.Await(t, "name", "run.resync") // the dispatcher reads nothing more on its own

	refusing.Refuse.Store(true)
	expire() // the deadline is due; its write to the record is refused
	<-refusing.Refused
	refusing.Refuse.Store(false)
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": model.SummaryNoPush})
	cancelled, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State)
	require.Equal(t, model.SummaryNoPush, cancelled.Summary)
}
