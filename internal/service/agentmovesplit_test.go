package service_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// The dispatch reads a run and its assignment while the run moves off its agent and to another.
// Each test holds the read between its two statements: what it answers is of one moment all the
// same, so nothing of the other agent's assignment passes for the first one's.

// standstill holds whoever passes it until it is opened.
type standstill struct{ reached, open chan struct{} }

func newStandstill() standstill {
	return standstill{reached: make(chan struct{}), open: make(chan struct{})}
}

func (g standstill) pass(t *testing.T) {
	close(g.reached)
	select {
	case <-g.open:
	case <-time.After(30 * time.Second):
		t.Error("a gate was never opened")
	}
}

func (g standstill) await(t *testing.T) {
	t.Helper()
	select {
	case <-g.reached:
	case <-time.After(30 * time.Second):
		t.Fatal("a gate was never reached")
	}
}

// holdAssignmentsRead holds the first statement that reads runs' assignments for a read whose
// context mark made: no other read of the server passes for it.
func holdAssignmentsRead(t *testing.T, application *testapplication.Application) (held standstill, mark func(context.Context) context.Context) {
	type marked struct{}
	held = newStandstill()
	var passed atomic.Bool
	application.BeforeStatement(func(ctx context.Context, sql string) {
		if ctx.Value(marked{}) != nil && strings.Contains(sql, "-- name: ListHeadAssignmentsOfRuns ") && passed.CompareAndSwap(false, true) {
			held.pass(t)
		}
	})
	return held, func(ctx context.Context) context.Context { return context.WithValue(ctx, marked{}, true) }
}

// Each read of running runs that the dispatch takes answers a run and its assignment as they were
// when it began, though the run moved off its agent in between.
func TestARunAndItsAssignmentAreReadAtOneMoment(t *testing.T) {
	t.Parallel()
	for name, reading := range map[string]struct {
		read func(ctx context.Context, runs *service.RunService, agent, run uuid.UUID) ([]model.Run, error)
	}{
		"by id": {func(ctx context.Context, runs *service.RunService, _, run uuid.UUID) ([]model.Run, error) {
			read, err := runs.ByID(ctx, run)
			if err != nil {
				return nil, err
			}
			return []model.Run{*read}, nil
		}},
		"by id, with the clock": {func(ctx context.Context, runs *service.RunService, _, run uuid.UUID) ([]model.Run, error) {
			read, _, err := runs.ByIDAt(ctx, run)
			if err != nil {
				return nil, err
			}
			return []model.Run{*read}, nil
		}},
		"the running runs": {func(ctx context.Context, runs *service.RunService, _, _ uuid.UUID) ([]model.Run, error) {
			return runs.InStates(ctx, model.RunStateRunning)
		}},
		"an agent's running runs": {func(ctx context.Context, runs *service.RunService, agent, _ uuid.UUID) ([]model.Run, error) {
			return runs.RunningOfAgent(ctx, agent)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := onAgents(t)
			first, _, assign := movingRun(t, application)
			held, mark := holdAssignmentsRead(t, application)
			type answer struct {
				runs []model.Run
				err  error
			}
			answered := make(chan answer, 1)
			ctx := testapplication.Bounded(t)
			marked := mark(ctx)
			go func() {
				runs, err := reading.read(marked, application.Runs, first.key, assign.Assignment)
				answered <- answer{runs, err}
			}()
			held.await(t)
			_, err := application.Runs.MoveOffAgent(ctx, assign.Assignment, model.Moved{Agent: first.key, Reason: "it failed"}, assign.Fence)
			require.NoError(t, err)
			close(held.open)

			got := <-answered
			require.NoError(t, got.err)
			require.Len(t, got.runs, 1)
			require.Equal(t, model.RunStateRunning, got.runs[0].State)
			require.Equal(t, assign.Fence, got.runs[0].Fence())
			require.Equal(t, model.AssignmentStateAssigned, got.runs[0].Assignment.State)
		})
	}
}

func TestAReportsReadOfAMovedRunDoesNotEndItsNextAssignment(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := movingRun(t, application)
	report := unprepared(assign, model.PreparationContainer, "it failed")
	first.Send(report)
	var settled protocol.Settled
	first.Read(protocol.TypeSettled, &settled)

	read, mark := holdAssignmentsRead(t, application)
	application.Execution.Dispatcher.MarkNextRunRead(mark)
	taken := newStandstill()
	application.Execution.Dispatcher.AfterNextTake(func() { taken.pass(t) })
	first.Send(report) // refused: the dispatch reads what the record shows of the run
	read.await(t)
	second.Capacity(1, 1, 0)
	taken.await(t)
	close(read.open)
	require.Eventually(t, func() bool { // the report is done with once what it read is taken
		return !application.Execution.Dispatcher.VerdictPending(assign.Assignment)
	}, 30*time.Second, 10*time.Millisecond)
	close(taken.open)

	var next protocol.Assign
	second.Read(protocol.TypeAssign, &next)
	require.Equal(t, assign.Assignment, next.Assignment)
}

func TestAResumesReadOfAMovingRunDoesNotHoldItAtTheNextFence(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	first, second, assign := movingRun(t, application)
	read, mark := holdAssignmentsRead(t, application)
	committed := newStandstill()
	application.Execution.Dispatcher.AfterNextMoveOff(func() { committed.pass(t) })
	resumed := make(chan []error, 1)
	ctx, cancel := database.BoundContext(t.Context(), time.Minute)
	defer cancel()
	go func() { resumed <- application.Execution.Dispatcher.Reread(mark(ctx)) }()
	read.await(t)
	first.Send(unprepared(assign, model.PreparationContainer, "it failed"))
	committed.await(t)
	close(read.open)
	require.Empty(t, <-resumed)
	close(committed.open)
	second.Capacity(1, 1, 0)

	var next protocol.Assign
	second.Read(protocol.TypeAssign, &next)
	require.Equal(t, assign.Assignment, next.Assignment)
}

func TestAWelcomesReadOfAMovingRunKeepsTheNextAgentsDeadline(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, RecordAttemptTimeout: time.Minute, AgentAfterFunc: afterFunc,
	})
	first, second, assign := movingRun(t, application)
	report := unprepared(assign, model.PreparationContainer, "it failed")

	lock, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = lock.Rollback(t.Context()) }()
	_, err = lock.Exec(t.Context(), "SELECT id FROM runs WHERE id = $1 FOR NO KEY UPDATE", assign.Assignment)
	require.NoError(t, err)
	first.Send(report)
	awaitMoveWaiting(t, application)
	read, mark := holdAssignmentsRead(t, application)
	application.Execution.Dispatcher.MarkNextRunningRead(mark)
	held, err := json.Marshal(protocol.Held{
		Assignment: report.Assignment, Fence: report.Fence, Outcome: &report.Outcome, Unprepared: report.Unprepared,
	})
	require.NoError(t, err)
	hello := first.hello
	hello.Holding = []json.RawMessage{held}
	again := application.DialAgent(t, testapplication.AgentDial{Key: first.keyOf})
	again.Send(hello)
	read.await(t)
	require.NoError(t, lock.Commit(t.Context()))
	second.Capacity(1, 1, 0)
	var next protocol.Assign
	second.Read(protocol.TypeAssign, &next)
	require.Equal(t, assign.Assignment, next.Assignment)
	close(read.open)
	var welcome protocol.Welcome
	again.Read(protocol.TypeWelcome, &welcome)

	// The second agent never reports: its assignment's backstop ends the run.
	require.Eventually(t, func() bool {
		for len(armed) > 0 {
			if timer := <-armed; isBackstop(timer.delay) {
				timer.work()
			}
		}
		return runState(t, application, assign.Assignment) == model.RunStateFinished
	}, 30*time.Second, 50*time.Millisecond)
}

func runState(t *testing.T, application *testapplication.Application, id uuid.UUID) model.RunState {
	t.Helper()
	run, err := application.Runs.ByID(testapplication.Bounded(t), id)
	require.NoError(t, err)
	return run.State
}

// awaitMoveWaiting waits until a statement of the database waits for a lock.
func awaitMoveWaiting(t *testing.T, application *testapplication.Application) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting bool
		err := application.Pool.QueryRow(t.Context(),
			"SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')").Scan(&waiting)
		return err == nil && waiting
	}, 30*time.Second, 10*time.Millisecond, "nothing waits for a lock")
}
