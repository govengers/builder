package model_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// heldUnit is a unit's assignment held by agent at fence 2.
func heldUnit(agent uuid.UUID) model.Assignment {
	return model.Assignment{
		ID: uuid.New(), Run: uuid.New(), Kind: model.AssignmentKindUnit, Agent: agent, Session: uuid.New(), Fence: 2,
		State: model.AssignmentStateAssigned,
	}
}

// An assignment's agent finishes it under its fence, with what the leader saw and the sandbox's
// kind; another agent's or fence's verdict, or one of an ended assignment, is a conflict (B83).
func TestAnAssignmentIsFinishedByItsAgentsVerdictOnly(t *testing.T) {
	t.Parallel()
	agent := uuid.New()
	held := heldUnit(agent)
	delivered, reported := time.Now(), time.Now().Add(time.Second)
	exit := 1
	verdict := model.AgentVerdict{
		Agent: agent, Fence: 2, Outcome: model.Outcome{Verdict: model.VerdictRed, ExitCode: &exit, Summary: "one test failed"},
		Stages: model.Stages{Delivered: &delivered, Reported: &reported}, LogBytes: 9, SandboxKind: "cold",
	}

	finished, err := held.FinishedOn(verdict)

	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateFinished, finished.State)
	require.Equal(t, verdict.Outcome, finished.Outcome)
	require.Equal(t, int64(9), *finished.LogBytes)
	require.Equal(t, &delivered, finished.Delivered)
	require.Equal(t, &reported, finished.Reported)
	require.Equal(t, "cold", finished.SandboxKind)
	for name, other := range map[string]model.AgentVerdict{
		"another agent": {Agent: uuid.New(), Fence: 2, Outcome: verdict.Outcome},
		"another fence": {Agent: agent, Fence: 1, Outcome: verdict.Outcome},
	} {
		_, err := held.FinishedOn(other)
		require.ErrorIs(t, err, model.ErrConflict, name)
	}
	_, err = finished.FinishedOn(verdict)
	require.ErrorIs(t, err, model.ErrConflict, "it ended")
}

// The leader gives an assignment up errored, keeping what it saw of it; once, and only for the
// agent and fence that hold it (B85, B86).
func TestAnAssignmentIsGivenUpOnceByItsAgentAndFence(t *testing.T) {
	t.Parallel()
	agent := uuid.New()
	held := heldUnit(agent)
	delivered := time.Now()

	givenUp, err := held.GivenUpOn(model.GiveUp{Agent: agent, Fence: 2, Summary: model.SummaryLostAgent, Seen: model.Stages{Delivered: &delivered}})

	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateGivenUp, givenUp.State)
	require.Equal(t, model.Errored(model.SummaryLostAgent), givenUp.Outcome)
	require.Equal(t, &delivered, givenUp.Delivered)
	_, err = givenUp.GivenUpOn(model.GiveUp{Agent: agent, Fence: 2, Summary: model.SummaryLostAgent})
	require.ErrorIs(t, err, model.ErrConflict, "given up once")
	_, err = held.GivenUpOn(model.GiveUp{Agent: agent, Fence: 3, Summary: model.SummaryLostAgent})
	require.ErrorIs(t, err, model.ErrConflict, "another fence")
}

// An assignment's bound (B85, B123): a unit's is its timeout plus its sandbox's 30 s of grace, so
// the binary's own timeout reports first; a build's, the recipe's timeout plus the upload of its
// binaries (B143); an M3 command's, the recipe's timeout.
func TestAnAssignmentsBoundIsItsKinds(t *testing.T) {
	t.Parallel()
	run := model.Run{Recipe: model.Recipe{Timeout: time.Hour, Units: &model.Units{Timeout: 10 * time.Minute}}}

	require.Equal(t, 10*time.Minute+30*time.Second, run.AssignmentBound(model.AssignmentKindUnit))
	require.Equal(t, time.Hour+model.BuildUploadBound, run.AssignmentBound(model.AssignmentKindBuild))
	require.Equal(t, time.Hour, run.AssignmentBound(model.AssignmentKindCommand))
}

// Only a given-up unit's assignment is taken again, under the next fence and with nothing left of
// the agent before (B143).
func TestAGivenUpUnitAssignmentIsTakenAgain(t *testing.T) {
	ended := time.Now()
	given := model.Assignment{
		ID: uuid.New(), Run: uuid.New(), Kind: model.AssignmentKindUnit, Unit: "example.com/shop", Attempt: 1, Agent: uuid.New(), Session: uuid.New(),
		Fence: 2, State: model.AssignmentStateGivenUp, EndedAt: &ended, Delivered: &ended, Outcome: model.Errored(model.SummaryLostAgent),
		SandboxID: "sandbox", Payload: json.RawMessage(`{"a":1}`),
	}
	agent, session, payload := uuid.New(), uuid.New(), json.RawMessage(`{"a":2}`)

	taken, err := given.TakenAgain(agent, session, payload)

	require.NoError(t, err)
	require.Equal(t, model.Assignment{
		ID: given.ID, Run: given.Run, Kind: model.AssignmentKindUnit, Unit: given.Unit, Attempt: 1, Agent: agent, Session: session, Fence: 3,
		State: model.AssignmentStateAssigned, Payload: payload,
	}, taken)
	_, err = taken.TakenAgain(agent, session, payload)
	require.ErrorIs(t, err, model.ErrConflict, "one held is not taken again")
	given.Kind = model.AssignmentKindBuild
	_, err = given.TakenAgain(agent, session, payload)
	require.ErrorIs(t, err, model.ErrConflict, "a build is not")
}

// A units run is not finished by a verdict that names it while its build is held: only a command's
// assignment is its run's verdict (B123).
func TestARunIsNotFinishedByAVerdictWhileItsBuildIsHeld(t *testing.T) {
	t.Parallel()
	id, agent := uuid.New(), uuid.New()
	build := model.Assignment{ID: uuid.New(), Run: id, Kind: model.AssignmentKindBuild, Agent: agent, Fence: 1, State: model.AssignmentStateAssigned}
	run := model.Run{ID: id, State: model.RunStateRunning, Assignment: &build}

	_, err := run.FinishedOn(model.AgentVerdict{Agent: agent, Fence: 1, Outcome: model.Outcome{Verdict: model.VerdictGreen}})

	require.ErrorIs(t, err, model.ErrConflict)
}
