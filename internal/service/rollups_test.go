package service_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// rollupFixture is a fact service keeping rollups in Berlin's days, on a clock the test sets.
type rollupFixture struct {
	repositories *testapplication.Repositories
	facts        *service.FactService
	events       *testapplication.Events
	now          time.Time
	project      uuid.UUID
}

func newRollupFixture(t *testing.T, now time.Time, retentionDays int) *rollupFixture {
	t.Helper()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	fixture := &rollupFixture{repositories: repositories, events: &testapplication.Events{}, now: now, project: uuid.New()}
	facts, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: repositories.Facts, Emitter: fixture.events, RetentionDays: retentionDays,
		RollupRepository: repositories.Rollups, TimeZone: berlin, Now: func() time.Time { return fixture.now },
	})
	require.NoError(t, err)
	fixture.facts = facts
	return fixture
}

// record writes the fact of a run of the project's recipe that ended at finishedAt with verdict,
// a minute after its request.
func (f *rollupFixture) record(t *testing.T, recipe string, finishedAt time.Time, verdict model.Verdict) {
	t.Helper()
	created := finishedAt.Add(-time.Minute)
	_, err := f.repositories.Facts.Record(t.Context(), []model.Run{{
		ID: uuid.New(), ProjectID: f.project, Project: "shop", State: model.RunStateFinished, Verdict: verdict,
		Recipe: model.Recipe{Name: recipe, Kind: model.RecipeKindCheck}, RequestedBy: uuid.New(), CreatedAt: created, FinishedAt: &finishedAt,
	}})
	require.NoError(t, err)
}

func (f *rollupFixture) day(t *testing.T, project string, day time.Time) model.RunRollup {
	t.Helper()
	rollups, err := f.repositories.Rollups.Rollups(t.Context(), project, day, day)
	require.NoError(t, err)
	require.Len(t, rollups, 1, "the rollup of %s", day.Format(time.DateOnly))
	return rollups[0]
}

// A day of the server's time zone spans two UTC partitions of the facts: Berlin's 4 December runs
// from 3 December 23:00 UTC to 4 December 23:00 UTC.
func TestADayOfTheTimeZoneReadsBothItsUTCPartitions(t *testing.T) {
	t.Parallel()
	december4 := time.Date(2026, 12, 4, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, december4.Add(23*time.Hour+30*time.Minute), 30)
	fixture.record(t, "check", time.Date(2026, 12, 3, 22, 30, 0, 0, time.UTC), model.VerdictRed)   // Berlin 3 December 23:30
	fixture.record(t, "check", time.Date(2026, 12, 3, 23, 30, 0, 0, time.UTC), model.VerdictRed)   // Berlin 4 December 00:30
	fixture.record(t, "check", time.Date(2026, 12, 4, 22, 30, 0, 0, time.UTC), model.VerdictGreen) // Berlin 4 December 23:30

	fixture.facts.RollUp(t.Context(), december4)
	day := fixture.day(t, "", december4)
	require.Equal(t, []int{2, 1, 1}, []int{day.Runs, day.Green, day.Red})
	require.Equal(t, 1, day.FixLoops, "the loop began with the red of the day before, which the state carried")
	require.Equal(t, int64(24*3600), day.FixLoopSeconds)
	require.Equal(t, 1, fixture.day(t, "", december4.AddDate(0, 0, -1)).Runs)
	require.Equal(t, 2, fixture.day(t, "shop", december4).Runs)
}

// Without a final day the pass computes every day of the retention, once; after it, a batch
// computes the days from the last final one on, and a late fact's day and those after it.
func TestTheRollupsBackfillOnceAndThenFollowTheBatches(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	fixture.record(t, "check", today.AddDate(0, 0, -5).Add(10*time.Hour), model.VerdictRed)

	fixture.facts.RollUp(t.Context(), today)
	backfill := fixture.events.Await(t, "name", "facts.roll_up")
	require.EqualValues(t, 8, backfill["rollups"].(map[string]any)["days"], "the seven days of the retention and today")
	require.Equal(t, 1, fixture.day(t, "", today.AddDate(0, 0, -5)).Runs)
	through, err := fixture.repositories.Rollups.Through(t.Context())
	require.NoError(t, err)
	require.Equal(t, &repository.RollupsThrough{Day: time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC), TimeZone: "Europe/Berlin"}, through)

	// a batch of today computes today only
	fixture.record(t, "check", today.Add(13*time.Hour), model.VerdictGreen)
	fixture.facts.RollUp(t.Context(), today.Add(13*time.Hour))
	require.EqualValues(t, 1, lastRollUp(t, fixture.events)["days"])
	require.Equal(t, 1, fixture.day(t, "", today).Runs)

	// a late fact of three days ago: its day and the days after it
	fixture.record(t, "check", today.AddDate(0, 0, -3).Add(time.Hour), model.VerdictGreen)
	fixture.facts.RollUp(t.Context(), today.AddDate(0, 0, -3).Add(time.Hour))
	require.EqualValues(t, 4, lastRollUp(t, fixture.events)["days"])
	require.Equal(t, 1, fixture.day(t, "", today.AddDate(0, 0, -3)).FixLoops, "the late green ended the loop of the red five days ago")
	require.Equal(t, 0, fixture.day(t, "", today).FixLoops, "today's green ended no loop any more")

	// after midnight, the next pass makes yesterday final
	fixture.now = today.AddDate(0, 0, 1).Add(time.Hour)
	fixture.facts.RollUp(t.Context(), fixture.now)
	require.EqualValues(t, 2, lastRollUp(t, fixture.events)["days"], "yesterday, now final, and today")
}

// A changed TIME_ZONE computes every day of the retention again, in the new zone's days.
func TestAChangedTimeZoneComputesEveryDayAgain(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	require.NoError(t, fixture.repositories.Rollups.SetThrough(t.Context(), today.AddDate(0, 0, -1), "UTC"))
	fixture.facts.RollUp(t.Context(), today)
	require.EqualValues(t, 8, lastRollUp(t, fixture.events)["days"])
}

// A day's rollup is written in place of the one it had: computing it again changes nothing.
func TestARollupComputedAgainIsTheSame(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	fixture.record(t, "check", today.Add(time.Hour), model.VerdictRed)
	fixture.record(t, "check", today.Add(2*time.Hour), model.VerdictGreen)
	fixture.facts.RollUp(t.Context(), today)
	first := fixture.day(t, "", today)
	fixture.facts.RollUp(t.Context(), today)
	require.Equal(t, first, fixture.day(t, "", today))
}

// The cost of a batch's pass at a busy day's volume (B118): today's facts read and the day's
// rollups written again. 2000 runs is several times the deployed instance's busiest day.
func TestABatchPassAtADaysVolumeIsBounded(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(23*time.Hour), 1)
	runs := make([]model.Run, 0, 2000)
	for index := range 2000 {
		finished := today.Add(time.Duration(index) * 40 * time.Second)
		verdict := []model.Verdict{model.VerdictGreen, model.VerdictRed, model.VerdictGreen, model.VerdictErrored}[index%4]
		runs = append(runs, model.Run{
			ID: uuid.New(), ProjectID: fixture.project, Project: "shop", State: model.RunStateFinished, Verdict: verdict,
			Recipe: model.Recipe{Name: fmt.Sprintf("recipe-%d", index%20), Kind: model.RecipeKindCheck}, RequestedBy: uuid.New(),
			CreatedAt: finished.Add(-time.Minute), FinishedAt: &finished,
		})
	}
	_, err := fixture.repositories.Facts.Record(t.Context(), runs)
	require.NoError(t, err)
	fixture.facts.RollUp(t.Context(), today) // the backfill of the retention
	fixture.facts.RollUp(t.Context(), today) // a batch's pass: today only
	pass := lastRollUp(t, fixture.events)
	require.EqualValues(t, 1, pass["days"])
	t.Logf("a batch's pass over a day of 2000 runs took %v ms", pass["duration_ms"])
	milliseconds, err := strconv.ParseInt(fmt.Sprint(pass["duration_ms"]), 10, 64)
	require.NoError(t, err)
	require.Less(t, milliseconds, int64(2000), "well within the attempt's bound")
	require.Equal(t, 2000, fixture.day(t, "", today).Runs)
}

// lastRollUp is the rollups' fields of the latest rollup pass's event, which succeeded.
func lastRollUp(t *testing.T, events *testapplication.Events) map[string]any {
	t.Helper()
	passes := events.Matching("name", "facts.roll_up")
	require.NotEmpty(t, passes)
	last := passes[len(passes)-1]
	require.Equal(t, "success", last["outcome"], "%v", last)
	return last["rollups"].(map[string]any)
}
