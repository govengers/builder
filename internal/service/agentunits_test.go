package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// decisions records what a units run's decider is told (PR 4's stand-in).
type decisions struct {
	mutex   sync.Mutex
	ended   []model.Assignment
	results []json.RawMessage
	refuse  error           // the decision's answer while set: the end is rolled back
	calls   int             // every decision asked for, refused or not
	asked   json.RawMessage // the results of the last decision asked for
}

func (d *decisions) Decided(_ context.Context, ended model.Assignment, results json.RawMessage) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.calls++
	d.asked = results
	if d.refuse != nil {
		return d.refuse
	}
	d.ended, d.results = append(d.ended, ended), append(d.results, results)
	return nil
}

// The rest of a units source: a units run's build, units, cancel and lost agent are 3b-2's tests'.
func (*decisions) BuildOf(context.Context, model.Run) (protocol.BuildAssignment, error) {
	return protocol.BuildAssignment{}, nil
}

func (*decisions) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Units: 0}}, nil
}

func (*decisions) Next(context.Context, uuid.UUID, map[uuid.UUID]bool, map[uuid.UUID]int, func(context.Context, service.NewAssignment) (model.Assignment, error)) error {
	return nil
}
func (*decisions) RunCancelled(context.Context, model.Run) error { return nil }
func (d *decisions) seen() ([]model.Assignment, []json.RawMessage) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return append([]model.Assignment(nil), d.ended...), append([]json.RawMessage(nil), d.results...)
}

// unitsSetup is a leading application with a connected agent and a run running on it with one
// unit's assignment held by the agent's session, as a units run's dispatch writes it (B123); the
// leader took them up at its resume.
type unitsSetup struct {
	application *testapplication.Application
	agent       *testapplication.FakeAgent
	key         string
	decided     *decisions
	run, unit   uuid.UUID
}

func newUnitsSetup(t *testing.T, afterFunc func(time.Duration, func()) func() bool) *unitsSetup {
	t.Helper()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	decided := &decisions{}
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait,
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentUnits: decided, AgentAfterFunc: afterFunc},
	})
	keyID, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 0, 1) // no free slot: the run stays queued until the pause
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	unit := uuid.New()

	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	writeUnitAssignment(t, observer, heldUnit{run: run, unit: unit, agent: keyID, session: hello.Session})
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	return &unitsSetup{application: application, agent: agent, key: key, decided: decided, run: run, unit: unit}
}

// heldUnit names a unit's assignment to write: its run, its own id, the agent's key and session.
type heldUnit struct{ run, unit, agent, session uuid.UUID }

// writeUnitAssignment moves the run to running on the agent with one unit's assignment of the
// session, fence 1.
func writeUnitAssignment(t *testing.T, observer *pgx.Conn, held heldUnit) {
	t.Helper()
	run, unit, agent, session := held.run, held.unit, held.agent, held.session
	_, err := observer.Exec(t.Context(), `
		WITH running AS (UPDATE runs SET state = 'running', started_at = now(), agent_id = $2, command = NULL, units = $5 WHERE id = $1 RETURNING id)
		INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at)
		SELECT $3, id, 'unit', 'example.com/shop/cart', 1, $2, $4, 1, 'assigned', now() FROM running`, run, agent, unit, session, unitsDeclaration)
	require.NoError(t, err)
}

// assignmentOf reads an assignment of the record.
func assignmentOf(t *testing.T, application *testapplication.Application, id uuid.UUID) *model.Assignment {
	t.Helper()
	read, err := application.Runs.AssignmentByID(t.Context(), id)
	require.NoError(t, err)
	return read
}

// A unit's verdict ends its assignment alone, its unitResults handed to the run's decision in the
// same write, and its agent gets its settled: the run runs on, its verdict its planning's (B123).
func TestAUnitsVerdictIsDecidedWithItsResultsAndTheRunRunsOn(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)
	results, reference, err := protocol.NewUnitResults(setup.unit, 1, json.RawMessage(`{"exitStatus":1}`))
	require.NoError(t, err)
	exit := 1

	setup.agent.Send(results)
	setup.agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: setup.unit, Fence: 1, UnitResults: &reference,
		Outcome: protocol.Outcome{Verdict: "red", ExitCode: &exit, Summary: "one test failed"},
	})

	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, setup.unit, settled.Assignment)
	require.Equal(t, int64(1), settled.Fence)
	ended, payloads := setup.decided.seen()
	require.Len(t, ended, 1)
	require.Equal(t, model.AssignmentStateFinished, ended[0].State)
	require.Equal(t, model.VerdictRed, ended[0].Outcome.Verdict)
	require.Equal(t, "example.com/shop/cart", ended[0].Unit)
	require.JSONEq(t, `{"exitStatus":1}`, string(payloads[0]))
	require.Equal(t, model.AssignmentStateFinished, assignmentOf(t, setup.application, setup.unit).State)
	require.Equal(t, model.RunStateRunning, awaitRun(t, setup.application, setup.run, func(model.Run) bool { return true }).State, "the run runs on")
}

// A run lost with its files takes its units with it: none stays assigned to a finished run.
func TestARunWhoseFilesAreLostLeavesNoUnitAssigned(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)

	require.NoError(t, setup.application.Runs.LoseFiles(t.Context(), setup.run))

	lost := awaitRun(t, setup.application, setup.run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictErrored, lost.Verdict)
	require.Equal(t, model.SummaryLine(model.SummaryFilesLost), lost.Summary)
	require.Equal(t, model.AssignmentStateGivenUp, assignmentOf(t, setup.application, setup.unit).State)
}

// A unit whose agent is lost is given up after the grace: its assignment alone, decided without
// results, and the run runs on (B85).
func TestALostAgentsUnitIsGivenUpAlone(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	setup := newUnitsSetup(t, afterFunc)

	require.NoError(t, setup.agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()

	require.Eventually(t, func() bool {
		return assignmentOf(t, setup.application, setup.unit).State == model.AssignmentStateGivenUp
	}, 20*time.Second, 20*time.Millisecond)
	ended, payloads := setup.decided.seen()
	require.Len(t, ended, 1)
	require.Equal(t, model.Errored(model.SummaryLostAgent), ended[0].Outcome)
	require.Nil(t, payloads[0])
	require.Equal(t, model.RunStateRunning, awaitRun(t, setup.application, setup.run, func(model.Run) bool { return true }).State, "the run runs on")
}

// refuseWith makes the decision answer err until it is set to nil.
func (d *decisions) refuseWith(err error) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.refuse = err
}

// awaitRefusals waits until the decision was asked for and refused twice: the end was tried again.
func (d *decisions) awaitRefusals(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		d.mutex.Lock()
		defer d.mutex.Unlock()
		return d.calls >= 2
	}, 20*time.Second, 10*time.Millisecond, "the refused end is tried again")
}

// decisionErrors are the decision's errors of every class: whatever it answers, the end rolls back,
// nothing is settled, and the end is tried again, never read as the end's own conflict or absence.
var decisionErrors = map[string]error{
	"a timeout": context.DeadlineExceeded,
	"conflict":  fmt.Errorf("the run's first failure moved: %w", model.ErrConflict),
	"not found": fmt.Errorf("the run: %w", model.ErrNotFound),
	"invalid":   fmt.Errorf("the plan: %w", model.ErrInvalid),
}

// A decision that fails rolls the unit's verdict back, whatever its error: the unit stays held,
// nothing is settled, and the verdict is written again, decided then once (PR 4's decision and the
// end commit together).
func TestAUnitsEndThatItsDecisionRefusesIsTriedAgain(t *testing.T) {
	t.Parallel()
	for name, refusal := range decisionErrors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			setup := newUnitsSetup(t, nil)
			setup.decided.refuseWith(refusal)
			exit := 0

			setup.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: setup.unit, Fence: 1, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
			setup.decided.awaitRefusals(t)
			require.Equal(t, model.AssignmentStateAssigned, assignmentOf(t, setup.application, setup.unit).State, "refused: nothing written")
			setup.decided.refuseWith(nil)

			var settled protocol.Settled
			setup.agent.Read(protocol.TypeSettled, &settled) // the first settled is the decided end's
			require.Equal(t, setup.unit, settled.Assignment)
			require.Equal(t, model.AssignmentStateFinished, assignmentOf(t, setup.application, setup.unit).State)
			ended, _ := setup.decided.seen()
			require.Len(t, ended, 1, "decided once, on the retry")
		})
	}
}

// A give-up whose decision fails, whatever its error, is rolled back and tried again while it is
// valid: the unit stays held until a give-up is decided, once.
func TestAUnitsGiveUpThatItsDecisionRefusesIsTriedAgain(t *testing.T) {
	t.Parallel()
	for name, refusal := range decisionErrors {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			afterFunc, armed := deadlines()
			setup := newUnitsSetup(t, afterFunc)
			setup.decided.refuseWith(refusal)

			require.NoError(t, setup.agent.Connection.Close())
			grace := awaitTimer(t, armed, isGrace)
			go grace.work() // the give-up is tried until its decision is taken
			setup.decided.awaitRefusals(t)
			require.Equal(t, model.AssignmentStateAssigned, assignmentOf(t, setup.application, setup.unit).State, "refused: nothing written")
			setup.decided.refuseWith(nil)

			require.Eventually(t, func() bool {
				return assignmentOf(t, setup.application, setup.unit).State == model.AssignmentStateGivenUp
			}, 20*time.Second, 20*time.Millisecond)
			ended, _ := setup.decided.seen()
			require.Len(t, ended, 1, "decided once, on the retry")
		})
	}
}

// A unit held by an agent whose process restarted (another session's hello, not holding it) is
// given up "the agent restarted", its assignment alone (B86).
func TestARestartedAgentsUnitIsGivenUpAlone(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)
	again := setup.application.DialAgent(t, testapplication.AgentDial{Key: setup.key})
	again.Hello(testapplication.NewHello()) // a new session, holding nothing

	require.Eventually(t, func() bool {
		return assignmentOf(t, setup.application, setup.unit).State == model.AssignmentStateGivenUp
	}, 20*time.Second, 20*time.Millisecond)
	ended, _ := setup.decided.seen()
	require.Len(t, ended, 1)
	require.Equal(t, model.Errored(model.SummaryAgentRestarted), ended[0].Outcome)
	require.Equal(t, model.RunStateRunning, awaitRun(t, setup.application, setup.run, func(model.Run) bool { return true }).State)
}

// A report of another fence than the held unit's is refused and answered nothing: the unit is
// settled only where the record shows it ended, so its own report's settled is the first (B83).
func TestAReportOfAnotherFenceSettlesNoHeldUnit(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)
	exit := 0
	finished := protocol.Finished{Type: protocol.TypeFinished, Assignment: setup.unit, Fence: 2, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}}

	setup.agent.Send(finished)
	setup.application.Events.AwaitFields(t, map[string]string{"name": "run.agent_finish", "run.id": setup.unit.String(), "run.finish_refused": "true"})
	require.True(t, setup.application.Execution.Dispatcher.HoldsUnit(setup.unit))
	finished.Fence = 1
	setup.agent.Send(finished)

	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, int64(1), settled.Fence)
}

func (*decisions) RunQueued(context.Context, model.Run) error { return nil }

func (*decisions) Unserved(context.Context, uuid.UUID, func(model.Run) (string, bool)) error {
	return nil
}
