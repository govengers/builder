package service_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// fakeAgents are an implementation of service.Agents that executes one run, keeps one at the
// start, tells which runs were withdrawn, and whose execution ends with failure when set.
type fakeAgents struct {
	executing uuid.UUID
	keeps     uuid.UUID
	withdrawn chan uuid.UUID
	failure   error
	unread    error
	red       chan uuid.UUID
}

func (*fakeAgents) Offer(model.Run, time.Time) {}

func (a *fakeAgents) Coming(model.Run, int, []uuid.UUID) {}

func (a *fakeAgents) Reddened(split uuid.UUID, _ time.Time) {
	select {
	case a.red <- split:
	default:
	}
}

func (a *fakeAgents) Withdraw(run model.Run) {
	select {
	case a.withdrawn <- run.ID:
	default:
	}
}

func (*fakeAgents) Held(uuid.UUID) bool        { return false }
func (*fakeAgents) OwesLog(uuid.UUID) bool     { return false }
func (a *fakeAgents) Executing() []uuid.UUID   { return []uuid.UUID{a.executing} }
func (*fakeAgents) Unreadable() []uuid.UUID    { return nil }
func (a *fakeAgents) Keeps(run model.Run) bool { return run.ID == a.keeps }
func (*fakeAgents) Slots() (int, int)          { return 1, 1 }
func (*fakeAgents) Counts() (int, int)         { return 1, 0 }
func (*fakeAgents) Pause(bool)                 {}
func (*fakeAgents) Hold(bool)                  {}
func (*fakeAgents) Limit(map[uuid.UUID]int)    {}
func (*fakeAgents) Ready() error               { return nil }
func (a *fakeAgents) Reconcile(context.Context, context.Context) []error {
	if a.unread != nil {
		return []error{a.unread}
	}
	return nil
}
func (*fakeAgents) Resumed(context.Context) []error { return nil }
func (a *fakeAgents) Run(ctx context.Context) error {
	if a.failure != nil {
		return a.failure
	}
	<-ctx.Done()
	return nil
}
func (*fakeAgents) Stop() {}

// The dispatcher reads the runs its Agents execute again at a resynchronisation, through the
// seam: a run that ended while the feed was away is withdrawn from them (B72, B80).
func TestAResyncReadsTheRunsTheAgentsExecute(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	agents := &fakeAgents{executing: run, withdrawn: make(chan uuid.UUID, 1)}
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}, agents: agents})
	runDispatcher(t, dispatcher)

	select {
	case withdrawn := <-agents.withdrawn:
		require.Equal(t, run, withdrawn)
	case <-time.After(10 * time.Second):
		t.Fatal("the run the agents execute was never read again")
	}
}

// A running run the agents keep survives the reconciliation at the start; one they do not keep is
// finished as B66 says (B80, B85).
func TestARunTheAgentsKeepSurvivesTheStart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	projectID, commit := project(t, application)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), projectID, commit)
	require.NoError(t, err)
	kept, given := requestRef(t, application, commit), requestRef(t, application, commit)
	for _, run := range []uuid.UUID{kept, given} {
		_, err = application.Runs.Start(asAdmin(t, application), run, model.Start{
			ImageDigest: testapplication.DigestOf(sandboxImage), Tree: tree, WorkspaceCommit: commit, ExecutionPolicy: application.Execution.Policy,
		}, model.Stages{})
		require.NoError(t, err)
	}
	agents := &fakeAgents{keeps: kept, withdrawn: make(chan uuid.UUID, 1)}
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}, agents: agents})
	runDispatcher(t, dispatcher)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, dispatcher.AwaitReconciled(ctx))

	survivor, err := application.Runs.ByID(t.Context(), kept)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, survivor.State, "the agents keep it")
	finished, err := application.Runs.ByID(t.Context(), given)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, finished.State, "nobody keeps it")
}

// An execution that ends with an error ends the dispatcher with it: the feed is cancelled and
// Dispatcher.Run answers the error (B80).
func TestAnExecutionThatFailsEndsTheDispatcher(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	failure := errors.New("the agents are gone")
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}, agents: &fakeAgents{failure: failure}})
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(t.Context()) }()

	select {
	case err := <-stopped:
		require.ErrorIs(t, err, failure)
	case <-time.After(10 * time.Second):
		t.Fatal("the dispatcher outlived its execution")
	}
}

// Without the record of the agents' work the dispatcher does not serve: its establishment fails
// (B139: no run is given a slot beside assignments it does not count).
func TestARecordTheAgentsCouldNotReadEndsTheStart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	agents := &fakeAgents{unread: fmt.Errorf("%w: a test", service.ErrRecordUnread)}
	dispatcher, _ := newDispatcher(t, application, dispatching{runs: application.Runs, feed: scriptedFeed{}, agents: agents})

	require.ErrorIs(t, dispatcher.Run(t.Context()), service.ErrRecordUnread)
}
