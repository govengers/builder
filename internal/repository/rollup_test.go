package repository_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

func utcDay(day int) time.Time { return time.Date(2026, 12, day, 0, 0, 0, 0, time.UTC) }

// The retention keeps each recipe's latest state before its boundary, even when a retained day
// has a later one: computing a retained day before that later state again starts from it (B118).
func TestTheRetentionKeepsEachRecipesLatestStateBeforeItsBoundary(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	rollups := repositories.Rollups
	project := uuid.New()
	opened := utcDay(1).Add(9 * time.Hour)
	state := func(since *time.Time) []model.LoopState {
		return []model.LoopState{{LoopKey: model.LoopKey{ProjectID: project, Recipe: "check"}, Project: "shop", OpenSince: since}}
	}
	require.NoError(t, rollups.ReplaceDay(t.Context(), utcDay(1), nil, state(nil), nil))
	require.NoError(t, rollups.ReplaceDay(t.Context(), utcDay(2), nil, state(&opened), nil))
	require.NoError(t, rollups.ReplaceDay(t.Context(), utcDay(8), nil, state(nil), nil))

	_, err := rollups.DeleteBefore(t.Context(), utcDay(5))
	require.NoError(t, err)
	before, err := rollups.LoopStatesBefore(t.Context(), utcDay(6))
	require.NoError(t, err)
	require.Equal(t, state(&opened), normalized(before), "the loop open on 2 December still enters the retained days")
	var days []time.Time
	rows, err := pool.Query(t.Context(), "SELECT day FROM run_rollup_states ORDER BY day")
	require.NoError(t, err)
	for rows.Next() {
		var day time.Time
		require.NoError(t, rows.Scan(&day))
		days = append(days, day.UTC())
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []time.Time{utcDay(2), utcDay(8)}, days, "the state of 1 December, which 2 December replaced, went")
}

// normalized drops the location the database's timestamps carry.
func normalized(states []model.LoopState) []model.LoopState {
	for index, state := range states {
		if state.OpenSince != nil {
			since := state.OpenSince.UTC()
			states[index].OpenSince = &since
		}
	}
	return states
}

// The states before a day are read a page at a time: none is dropped past the first page.
func TestEveryLoopStateIsReadPastAPage(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	project := uuid.New()
	states := make([]model.LoopState, 0, 2500)
	for index := range 2500 {
		states = append(states, model.LoopState{LoopKey: model.LoopKey{ProjectID: project, Recipe: "check-" + strconv.Itoa(index)}, Project: "shop"})
	}
	require.NoError(t, repositories.Rollups.ReplaceDay(t.Context(), utcDay(1), nil, states, nil))
	read, err := repositories.Rollups.LoopStatesBefore(t.Context(), utcDay(2))
	require.NoError(t, err)
	require.Len(t, read, 2500)
}
