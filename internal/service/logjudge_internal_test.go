package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// Where an attempt's log stands follows from the record and the claim alone, the first of pruned,
// taken back, coming, claimed and complete that holds (B128).
func TestAnAttemptsLogIsJudgedByRecordThenClaim(t *testing.T) {
	const running, finished = model.RunStateRunning, model.RunStateFinished
	const assigned, over = model.AssignmentStateAssigned, model.AssignmentStateFinished
	for name, judged := range map[string]struct {
		standing model.AttemptStanding
		claimed  bool
		log      attemptLog
	}{
		"pruned before all else":        {model.AttemptStanding{FilesPruned: true, Fence: 2, RunState: finished}, true, logPruned},
		"a higher fence":                {model.AttemptStanding{Fence: 2, State: assigned, RunState: running}, true, logTakenBack},
		"a higher fence, run ended":     {model.AttemptStanding{Fence: 2, State: over, RunState: finished}, false, logTakenBack},
		"queued again":                  {model.AttemptStanding{Fence: 1, Unit: model.UnitQueued, State: over, RunState: running}, true, logTakenBack},
		"queued in an ended run":        {model.AttemptStanding{Fence: 1, Unit: model.UnitQueued, State: over, RunState: finished}, false, logComplete},
		"decided without the execution": {model.AttemptStanding{Fence: 1, Unit: model.UnitDecided, Source: model.UnitBuild, State: over, RunState: running}, false, logTakenBack},
		"decided by the execution":      {model.AttemptStanding{Fence: 1, Unit: model.UnitDecided, Source: model.UnitExecuted, State: over, RunState: running}, false, logComplete},
		"under way":                     {model.AttemptStanding{Fence: 1, State: assigned, RunState: running}, false, logComing},
		"held in an ended run, claimed": {model.AttemptStanding{Fence: 1, State: assigned, RunState: finished}, true, logClaimed},
		"held in an ended run":          {model.AttemptStanding{Fence: 1, State: assigned, RunState: finished}, false, logComplete},
		"over, somebody may write":      {model.AttemptStanding{Fence: 1, State: over, RunState: running}, true, logClaimed},
		"over":                          {model.AttemptStanding{Fence: 1, State: over, RunState: running}, false, logComplete},
	} {
		require.Equal(t, judged.log, judgeAttempt(judged.standing, 1, judged.claimed), name)
	}
}

// The cap of the backoff ladder holds with its jitter.
func TestTheBackoffLadderNeverWaitsLongerThanItsCap(t *testing.T) {
	var worst time.Duration
	for range 1000 {
		worst = max(worst, retryBackoff(100))
	}
	require.LessOrEqual(t, worst, retryCap)
}
