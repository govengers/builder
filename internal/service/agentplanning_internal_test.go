package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A failing planning is tried ever later, and after minutes its run ends; an end that cannot be
// written leaves it waiting (B143).
func TestAPlanningThatFailsForGoodEndsItsRun(t *testing.T) {
	start := time.Now().Add(-time.Hour)
	waiting := waitingRun{run: uuid.New()}
	for after, wait := range map[time.Duration]time.Duration{0: assignRetry, 8 * time.Second: 8 * time.Second, time.Minute: planningRetryBound} {
		waiting.failingSince = start
		if after == 0 {
			waiting.failingSince = time.Time{}
		}
		waiting.planningFailedAt(start.Add(after))
		require.Equal(t, wait, waiting.notBefore.Sub(start.Add(after)), "after %s", after)
	}

	var ended []uuid.UUID
	var broken error
	dispatch := &AgentDispatch{attemptTimeout: time.Second, endErrored: func(_ context.Context, id uuid.UUID, _ string) (*model.Run, error) {
		ended = append(ended, id)
		return nil, broken
	}}
	cause := &planningError{cause: errors.New("the repository is away")}

	young := waitingRun{run: uuid.New(), planningTries: planningTries{failingSince: time.Now().Add(-planningPatience / 2)}}
	require.False(t, movedMeanwhile(dispatch.giveUpPlanning(t.Context(), young, dispatch.period, cause)))
	require.Empty(t, ended)

	old := waitingRun{run: uuid.New(), planningTries: planningTries{failingSince: time.Now().Add(-planningPatience)}}
	broken = errors.New("the record is away")
	require.False(t, movedMeanwhile(dispatch.giveUpPlanning(t.Context(), old, dispatch.period, cause)))
	broken = nil
	require.True(t, movedMeanwhile(dispatch.giveUpPlanning(t.Context(), old, dispatch.period, cause)))
	require.Equal(t, []uuid.UUID{old.run, old.run}, ended)
}

// What failed to plan at a queue before another leading period counts nothing in it (B143).
func TestAQueuesPlanningCountsAnewInAnotherPeriod(t *testing.T) {
	t.Parallel()
	now := time.Now()
	intake := &IntakeService{planning: map[uuid.UUID]planningTries{}, now: func() time.Time { return now }}
	run := uuid.New()
	require.False(t, intake.planningOverdue(run))

	now = now.Add(planningPatience)
	intake.NewPeriod()

	require.False(t, intake.planningOverdue(run), "the first failure of this period")
	now = now.Add(planningPatience)
	require.True(t, intake.planningOverdue(run))
}

// The backoff's jitter does not take it over its cap (B143).
func TestARetryWaitsNoLongerThanItsCap(t *testing.T) {
	t.Parallel()
	for range 1000 {
		require.LessOrEqual(t, retryBackoff(20), retryCap)
	}
}
