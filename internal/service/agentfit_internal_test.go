package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// A unit goes only to an agent that executes under the run's policy (B143).
func TestAUnitGoesOnlyToAnAgentThatFitsItsRun(t *testing.T) {
	t.Parallel()
	dispatch, fitting, _ := servingDispatch(t, &recordingConnection{})
	other := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), delivered: deliveries{}}
	dispatch.agents[other.key] = other
	dispatch.hub.current = map[uuid.UUID]*agentLink{fitting.key: {scope: model.NewAgentScope(nil, nil), policy: "p1"}, other.key: {scope: model.NewAgentScope(nil, nil), policy: "p2"}}
	dispatch.hub.pool.report(other.key, knownPool())
	run := unitsRunOn(fitting)
	run.ImageDigest, run.ExecutionPolicy = "sha256:known", run.Shard.Policy("p1")

	require.NoError(t, dispatch.fitUnit(fitting, run))
	require.ErrorIs(t, dispatch.fitUnit(other, run), ErrAgentUnfit)
}

// A green needs results that are valid and passed; the command's time and the not-cached notice
// are kept (B123, B129).
func TestAUnitIsGreenOnlyWithResultsThatPassed(t *testing.T) {
	t.Parallel()
	green := model.Assignment{Outcome: model.Outcome{Verdict: model.VerdictGreen}, AgentStages: model.AgentStages{model.StageCommand: time.Second}}

	for _, results := range []string{"", "{", `{"exitStatus":1,"evidence":{"outcome":"red"},"inputLog":""}`} {
		require.Equal(t, model.VerdictErrored, unitDecision(green, []byte(results)).Outcome, results)
	}
	decided := unitDecision(green, []byte(`{"exitStatus":0,"evidence":{"outcome":"green"},"inputLog":null,"notice":"`+units.NotCachedNotice+`"}`))
	require.Equal(t, model.VerdictGreen, decided.Outcome)
	require.Equal(t, model.UnitNotCached, decided.Notice)
	require.Equal(t, time.Second, *decided.Duration)
}

// A failing planning's time and an image's wait are a leading period's: a resume starts them anew.
func TestAResumeStartsThePlanningStateAnew(t *testing.T) {
	t.Parallel()
	dispatch, _, _ := servingDispatch(t, &recordingConnection{})
	recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
	dispatch.queue.waiting = []waitingRun{{run: uuid.New(), strandedSince: time.Now().Add(-time.Hour), planningTries: planningTries{failingSince: time.Now().Add(-time.Hour), notBefore: time.Now().Add(time.Hour)}}}
	dispatch.unserved = map[uuid.UUID]*unservedWait{uuid.New(): {stop: func() bool { return true }}}

	dispatch.Pause(true)
	require.Empty(t, dispatch.Resumed(t.Context()))

	require.Len(t, dispatch.queue.waiting, 1)
	require.Zero(t, dispatch.queue.waiting[0].failingSince)
	require.Zero(t, dispatch.queue.waiting[0].notBefore)
	require.Zero(t, dispatch.queue.waiting[0].strandedSince)
	require.Empty(t, dispatch.unserved)
}
