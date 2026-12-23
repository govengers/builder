package patience_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/patience"
)

func TestBudgetCountsOnlyAnsweredAttemptsWithoutProgress(t *testing.T) {
	budget := patience.New(patience.Limits{MaximumAttempts: 2})
	next := func(failure patience.Failure) error {
		failure.Since = time.Now()
		_, err := budget.Next(failure)
		return err
	}

	require.NoError(t, next(patience.Failure{}))
	require.NoError(t, next(patience.Failure{Unanswered: true}))
	require.NoError(t, next(patience.Failure{Progressed: true}))
	require.NoError(t, next(patience.Failure{}))
	require.EqualError(t, next(patience.Failure{}), "gave up after 2 attempts")
}

func TestBudgetStartsWhereNothingWasHeardAnyMore(t *testing.T) {
	budget := patience.New(patience.Limits{Patience: time.Minute})

	_, err := budget.Next(patience.Failure{Since: time.Now().Add(-time.Minute), Unanswered: true})

	require.EqualError(t, err, "no progress from the server for 1m0s")
}

func TestBudgetWaitsAsAskedWithinWhatIsLeft(t *testing.T) {
	budget := patience.New(patience.Limits{Patience: time.Minute})

	asked, err := budget.Next(patience.Failure{Since: time.Now(), RetryAfter: 5 * time.Second})
	require.NoError(t, err)
	capped, err := budget.Next(patience.Failure{Since: time.Now(), RetryAfter: time.Hour})
	require.NoError(t, err)

	require.GreaterOrEqual(t, asked, 5*time.Second)
	require.LessOrEqual(t, asked, 6*time.Second, "jitter above what was asked")
	require.LessOrEqual(t, capped, time.Minute)
	endless, err := budget.Next(patience.Failure{Since: time.Now(), RetryAfter: math.MaxInt64})
	require.NoError(t, err)
	require.Greater(t, endless, 50*time.Second, "capped, not wrapped around")
	require.LessOrEqual(t, endless, time.Minute)
}

func TestBudgetNamesTheCauseOfTheLastAttemptItDidNotCut(t *testing.T) {
	budget := patience.New(patience.Limits{Patience: time.Second, InitialBackoff: time.Hour, MaximumBackoff: time.Hour})
	refused := errors.New("connection refused")

	wait, err := budget.Next(patience.Failure{Since: time.Now(), Unanswered: true, Cause: refused})
	require.NoError(t, err)
	var spent *patience.SpentError
	require.ErrorAs(t, budget.Await(t.Context(), wait), &spent, "no attempt begins without time")
	require.Equal(t, refused, spent.Cause)
	_, err = budget.Next(patience.Failure{Since: time.Now(), Unanswered: true, Cause: errors.New("i/o timeout"), Cut: true})

	require.ErrorAs(t, err, &spent)
	require.Equal(t, refused, spent.Cause)
}
