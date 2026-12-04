package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// fakeAgents are an implementation of service.Agents that executes one run and tells which runs
// were withdrawn.
type fakeAgents struct {
	executing uuid.UUID
	withdrawn chan uuid.UUID
}

func (*fakeAgents) Offer(uuid.UUID, time.Time) {}

func (a *fakeAgents) Withdraw(run uuid.UUID, _ model.RunState) {
	select {
	case a.withdrawn <- run:
	default:
	}
}

func (*fakeAgents) Held(uuid.UUID) bool                                { return false }
func (a *fakeAgents) Executing() []uuid.UUID                           { return []uuid.UUID{a.executing} }
func (*fakeAgents) Unreadable() []uuid.UUID                            { return nil }
func (*fakeAgents) Keeps(model.Run) bool                               { return false }
func (*fakeAgents) Slots() (int, int)                                  { return 1, 1 }
func (*fakeAgents) Counts() (int, int)                                 { return 1, 0 }
func (*fakeAgents) Pause(bool)                                         {}
func (*fakeAgents) Ready() error                                       { return nil }
func (*fakeAgents) Reconcile(context.Context, context.Context) []error { return nil }
func (*fakeAgents) Run(ctx context.Context) error                      { <-ctx.Done(); return nil }
func (*fakeAgents) Stop()                                              {}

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
