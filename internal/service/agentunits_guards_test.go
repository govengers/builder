package service_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// errRefused is a decision that fails, for as long as the test wants.
var errRefused = errors.New("the planning is away")

// A unit's accepted is its assignment's delivery and names its sandbox, which its verdict records
// (B91, B99), as an M3 run's does.
func TestAUnitRecordsItsDeliveryAndItsSandbox(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)
	delivered := time.Now().UTC().Truncate(time.Microsecond)
	exit := 0

	setup.agent.Send(protocol.AssignmentEvent{Type: protocol.TypeAccepted, Assignment: setup.unit, Fence: 1, Sandbox: "cold", At: delivered})
	setup.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: setup.unit, Fence: 1, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)

	ended := assignmentOf(t, setup.application, setup.unit)
	require.Equal(t, model.AssignmentStateFinished, ended.State)
	require.NotNil(t, ended.Delivered)
	require.Equal(t, delivered, ended.Delivered.UTC(), "its accepted is its delivery")
	require.Equal(t, "cold", ended.SandboxKind)
}

// A unit given up after its accepted keeps its delivery (B85): what the leader saw of it.
func TestAGivenUpUnitKeepsItsDelivery(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	setup := newUnitsSetup(t, afterFunc)
	delivered := time.Now().UTC().Truncate(time.Microsecond)
	setup.agent.Send(protocol.AssignmentEvent{Type: protocol.TypeAccepted, Assignment: setup.unit, Fence: 1, Sandbox: "ready", At: delivered})
	require.Eventually(t, func() bool { // the accepted is taken before the connection goes
		return setup.application.Execution.Dispatcher.DeliveredOf(setup.unit) != nil
	}, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, setup.agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()

	ended := assignmentOf(t, setup.application, setup.unit)
	require.Equal(t, model.AssignmentStateGivenUp, ended.State)
	require.NotNil(t, ended.Delivered)
	require.Equal(t, delivered, ended.Delivered.UTC())
}

// A finished of a unit that ended already (a repeated report after its settled) is answered settled
// again from the record (B86), never a failure of the run path.
func TestARepeatedFinishedOfAnEndedUnitIsSettled(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)
	exit := 0
	finished := protocol.Finished{Type: protocol.TypeFinished, Assignment: setup.unit, Fence: 1, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}}

	setup.agent.Send(finished)
	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)
	setup.agent.Send(finished)
	var again protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &again)

	require.Equal(t, setup.unit, again.Assignment)
	require.Equal(t, string(model.RunStateFinished), again.State)
	setup.application.Events.AwaitFields(t, map[string]string{"name": "run.agent_finish", "run.id": setup.unit.String(), "run.finish_repeated": "true", "outcome": "success"})
	ended, _ := setup.decided.seen()
	require.Len(t, ended, 1, "decided once")
}

// A unit's verdict that loses to its give-up (both of fence 1) settles the unit at once: the
// record's end stands, the dispatch forgets it (B83, B86).
func TestAUnitsVerdictThatLostToItsGiveUpIsSettled(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)
	keyID := assignmentOf(t, setup.application, setup.unit).Agent
	_, err := setup.application.Runs.GiveUpAssignmentOnAgent(t.Context(), setup.unit, model.GiveUp{Agent: keyID, Fence: 1, Summary: model.SummaryLostAgent}, nil)
	require.NoError(t, err)
	exit := 0

	setup.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: setup.unit, Fence: 1, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)

	require.Equal(t, setup.unit, settled.Assignment)
	require.Equal(t, model.AssignmentStateGivenUp, assignmentOf(t, setup.application, setup.unit).State, "the give-up stands")
	require.False(t, setup.application.Execution.Dispatcher.HoldsUnit(setup.unit), "forgotten")
}

// A unit's backstop that finds it ended (its verdict won) settles it on its agent and forgets it.
func TestAUnitsBackstopThatLostToItsVerdictSettlesIt(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	setup := newUnitsSetup(t, afterFunc)
	keyID := assignmentOf(t, setup.application, setup.unit).Agent
	exit := 0
	_, err := setup.application.Runs.FinishAssignmentOnAgent(t.Context(), setup.unit,
		model.AgentVerdict{Agent: keyID, Fence: 1, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exit}},
		nil) // a verdict another leader wrote: this dispatch still holds the unit
	require.NoError(t, err)

	// the unit's backstop: 15 min, its 60 s and its sandbox's 30 s, and 5 min (B85, B123)
	go awaitTimer(t, armed, func(delay time.Duration) bool {
		return delay > 20*time.Minute && delay <= 21*time.Minute+30*time.Second
	}).work()
	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)

	require.Equal(t, setup.unit, settled.Assignment)
	require.Equal(t, model.AssignmentStateFinished, assignmentOf(t, setup.application, setup.unit).State, "the verdict stands")
	require.Eventually(t, func() bool { return !setup.application.Execution.Dispatcher.HoldsUnit(setup.unit) }, 5*time.Second, 10*time.Millisecond)
}

// A report repeated before its verdict is written carries its newer unitResults: the decision gets
// the last one (B123).
func TestARepeatedReportsResultsAreTheOnesDecided(t *testing.T) {
	t.Parallel()
	setup := newUnitsSetup(t, nil)
	setup.decided.refuseWith(errRefused)
	exit := 1
	for _, payload := range []string{`{"exitStatus":1}`, `{"exitStatus":2}`} {
		results, reference, err := protocol.NewUnitResults(setup.unit, 1, json.RawMessage(payload))
		require.NoError(t, err)
		setup.agent.Send(results)
		setup.agent.Send(protocol.Finished{
			Type: protocol.TypeFinished, Assignment: setup.unit, Fence: 1, UnitResults: &reference, Outcome: protocol.Outcome{Verdict: "red", ExitCode: &exit},
		})
		require.Eventually(t, func() bool { // this report's write was tried with its results
			setup.decided.mutex.Lock()
			defer setup.decided.mutex.Unlock()
			return string(setup.decided.asked) == payload
		}, 20*time.Second, 10*time.Millisecond)
	}
	setup.decided.refuseWith(nil)

	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)
	ended, payloads := setup.decided.seen()
	require.Len(t, ended, 1)
	require.JSONEq(t, `{"exitStatus":2}`, string(payloads[0]))
}
