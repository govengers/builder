package service_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/govengers/builder/internal/model"

	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// fenceGate holds the leader at the first retry: in Await, or as its fence is taken.
type fenceGate struct {
	before           bool
	reached, release chan struct{}
	waited, blocked  atomic.Bool
}

func (g *fenceGate) pause(ctx context.Context) {
	if !g.blocked.CompareAndSwap(false, true) {
		return
	}
	close(g.reached)
	select {
	case <-g.release:
	case <-ctx.Done():
	}
}

func (g *fenceGate) Await(ctx context.Context) error {
	g.waited.Store(true)
	if g.before {
		g.pause(ctx)
	}
	return ctx.Err()
}

func (g *fenceGate) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if g.waited.Load() && !g.before {
		g.pause(ctx)
	}
	return context.WithCancel(ctx)
}

type countedPlans struct {
	service.UnitsSource
	attempts chan time.Time
	calls    atomic.Int32
}

func (p *countedPlans) RunQueued(context.Context, model.Run) error {
	p.attempts <- time.Now()
	if p.calls.Add(1) <= 2 {
		return errors.New("temporary failure")
	}
	return nil
}

// Codex u2b-w, finding 2: a pause and resume while a retry waits for the leader, or before it took
// the fence, leaves the planning its new earliest time (B81, B143).
func TestARetryAcrossAResumeKeepsTheNewPlanningTime(t *testing.T) {
	t.Parallel()
	for _, before := range []bool{true, false} {
		t.Run(map[bool]string{true: "duringAwait", false: "beforeFence"}[before], func(t *testing.T) {
			t.Parallel()
			planning := &countedPlans{attempts: make(chan time.Time, 5)}
			app := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, OnAgents: true, AgentUnits: planning})
			projectID, _ := project(t, app)
			requested, err := app.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
			require.NoError(t, err)
			_, err = app.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", requested.ID, unitsDeclaration)
			require.NoError(t, err)
			caller := testapplication.NewCheckout(t)
			caller.Write("pushed.go", "package pushed\n")
			caller.Git("push", "--quiet", app.Execution.Remote.Path(projectID), caller.Snapshot()+":"+requested.RefName)
			gate := &fenceGate{before: before, reached: make(chan struct{}), release: make(chan struct{})}
			x := app.Execution
			dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{RunService: app.Runs, IntakeService: x.Intake, ExecutionService: x.Executions, AnswerService: x.Answers, Sandboxes: x.Sandboxes, Logs: x.Logs, ChangeFeed: scriptedFeed{}, Emitter: app.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(), Leadership: gate})
			require.NoError(t, err)
			runDispatcher(t, dispatcher)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, dispatcher.Resume(ctx))
			testapplication.Receive(t, planning.attempts, 5*time.Second, "first")
			testapplication.Receive(t, gate.reached, 5*time.Second, "retry")
			dispatcher.Pause()
			require.NoError(t, dispatcher.Resume(ctx))
			second := testapplication.Receive(t, planning.attempts, 5*time.Second, "resume planning")
			close(gate.release)
			third := testapplication.Receive(t, planning.attempts, 5*time.Second, "retry planning")
			require.GreaterOrEqual(t, third.Sub(second), time.Second)
		})
	}
}
