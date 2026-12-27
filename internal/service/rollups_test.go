package service_test

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// rollupFixture is a fact service keeping rollups in Berlin's days, on a clock the test sets.
type rollupFixture struct {
	repositories *testapplication.Repositories
	pool         *pgxpool.Pool
	facts        *service.FactService
	events       *testapplication.Events
	metrics      *prometheus.Registry
	now          time.Time
	project      uuid.UUID
}

func newRollupFixture(t *testing.T, now time.Time, retentionDays int) *rollupFixture {
	t.Helper()
	return newRollupFixtureIn(t, now, retentionDays, berlin)
}

// newRollupFixtureIn is a rollup fixture keeping the days of location.
func newRollupFixtureIn(t *testing.T, now time.Time, retentionDays int, location *time.Location) *rollupFixture {
	t.Helper()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	fixture := &rollupFixture{
		repositories: repositories, pool: pool, events: &testapplication.Events{}, metrics: prometheus.NewRegistry(), now: now, project: uuid.New(),
	}
	facts, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: repositories.Facts, Emitter: fixture.events, RetentionDays: retentionDays,
		RollupRepository: repositories.Rollups, TimeZone: location, Now: func() time.Time { return fixture.now },
		Registerer: fixture.metrics, Namespace: "builder",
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
	}}, nil)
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

	fixture.facts.RollUp(t.Context())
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

	fixture.facts.RollUp(t.Context())
	backfill := fixture.events.Await(t, "name", "facts.roll_up")
	require.EqualValues(t, 8, backfill["rollups"].(map[string]any)["days"], "the seven days of the retention and today")
	require.Equal(t, 1, fixture.day(t, "", today.AddDate(0, 0, -5)).Runs)
	through, err := fixture.repositories.Rollups.Through(t.Context())
	require.NoError(t, err)
	require.Equal(t, &repository.RollupsThrough{Day: time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC), TimeZone: "Europe/Berlin"}, through)

	// a batch of today computes today only
	fixture.record(t, "check", today.Add(13*time.Hour), model.VerdictGreen)
	fixture.facts.RollUp(t.Context())
	require.EqualValues(t, 1, lastRollUp(t, fixture.events)["days"])
	require.Equal(t, 1, fixture.day(t, "", today).Runs)

	// a late fact of three days ago: its day and the days after it
	fixture.record(t, "check", today.AddDate(0, 0, -3).Add(time.Hour), model.VerdictGreen)
	fixture.facts.RollUp(t.Context())
	require.EqualValues(t, 4, lastRollUp(t, fixture.events)["days"])
	require.Equal(t, 1, fixture.day(t, "", today.AddDate(0, 0, -3)).FixLoops, "the late green ended the loop of the red five days ago")
	require.Equal(t, 0, fixture.day(t, "", today).FixLoops, "today's green ended no loop any more")

	// after midnight, the next pass makes yesterday final
	fixture.now = today.AddDate(0, 0, 1).Add(time.Hour)
	fixture.facts.RollUp(t.Context())
	require.EqualValues(t, 2, lastRollUp(t, fixture.events)["days"], "yesterday, now final, and today")
}

// A changed TIME_ZONE computes every day of the retention again, in the new zone's days.
func TestAChangedTimeZoneComputesEveryDayAgain(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	require.NoError(t, fixture.repositories.Rollups.SetThrough(t.Context(), today.AddDate(0, 0, -1), "UTC"))
	fixture.facts.RollUp(t.Context())
	require.EqualValues(t, 8, lastRollUp(t, fixture.events)["days"])
}

// A day's rollup is written in place of the one it had: computing it again changes nothing.
func TestARollupComputedAgainIsTheSame(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	fixture.record(t, "check", today.Add(time.Hour), model.VerdictRed)
	fixture.record(t, "check", today.Add(2*time.Hour), model.VerdictGreen)
	fixture.facts.RollUp(t.Context())
	first := fixture.day(t, "", today)
	fixture.facts.RollUp(t.Context())
	require.Equal(t, first, fixture.day(t, "", today))
}

// The cost of a batch's pass at a busy day's volume (B118): today's facts read and the day's
// rollups written again. 2000 runs is several times the deployed instance's busiest day. What
// is compared is the statements, which do not grow with the day's runs below a page of them, not
// the pass's duration, which is the host's: that is held to the attempt's bound only. How the
// adding up grows is the model's test (TestADaysRollUpGrowsWithItsRunsNotTheirSquare).
func TestABatchPassAtADaysVolumeIsBounded(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	statementsOfAPass := func(volume int) int {
		fixture := newRollupFixture(t, today.Add(23*time.Hour), 1)
		runs := make([]model.Run, 0, volume)
		for index := range volume {
			finished := today.Add(time.Duration(index) * 40 * time.Second)
			verdict := []model.Verdict{model.VerdictGreen, model.VerdictRed, model.VerdictGreen, model.VerdictErrored}[index%4]
			runs = append(runs, model.Run{
				ID: uuid.New(), ProjectID: fixture.project, Project: "shop", State: model.RunStateFinished, Verdict: verdict,
				Recipe: model.Recipe{Name: fmt.Sprintf("recipe-%d", index%20), Kind: model.RecipeKindCheck}, RequestedBy: uuid.New(),
				CreatedAt: finished.Add(-time.Minute), FinishedAt: &finished,
			})
		}
		_, err := fixture.repositories.Facts.Record(t.Context(), runs, nil)
		require.NoError(t, err)
		fixture.facts.RollUp(t.Context()) // the backfill of the retention
		ctx, count := database.CountQueries(t.Context())
		fixture.facts.RollUp(ctx) // a batch's pass: today only
		pass := lastRollUp(t, fixture.events)
		require.EqualValues(t, 1, pass["days"])
		milliseconds, err := strconv.ParseInt(fmt.Sprint(pass["duration_ms"]), 10, 64)
		require.NoError(t, err)
		t.Logf("a batch's pass over a day of %d runs took %d ms", volume, milliseconds)
		require.Less(t, milliseconds, service.FactAttemptTimeout.Milliseconds(), "within the attempt's bound")
		require.Equal(t, volume, fixture.day(t, "", today).Runs)

		counted := wideevent.Begin(fixture.events, "counted")
		count.Record(counted)
		counted.Emit()
		statements, err := strconv.Atoi(fmt.Sprint(fixture.events.Await(t, "name", "counted")["db"].(map[string]any)["queries"]))
		require.NoError(t, err)
		return statements
	}
	of20, of2000 := statementsOfAPass(20), statementsOfAPass(2000)
	require.Positive(t, of20, "the pass's statements are counted")
	require.Equal(t, of20, of2000, "no statement per run")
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

// A late fact committed with its mark survives a crash before its pass: the next server computes
// the day again (B118).
func TestALateFactsDayIsComputedAfterACrashBeforeItsPass(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	fixture.facts.RollUp(t.Context())
	late := today.AddDate(0, 0, -3).Add(time.Hour)
	fixture.record(t, "check", late, model.VerdictGreen) // committed; the server ends before its pass
	restarted, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: fixture.repositories.Facts, Emitter: fixture.events, RetentionDays: 7,
		RollupRepository: fixture.repositories.Rollups, TimeZone: berlin, Now: func() time.Time { return fixture.now },
	})
	require.NoError(t, err)
	restarted.RollUp(t.Context())
	require.Equal(t, 1, fixture.day(t, "", today.AddDate(0, 0, -3)).Runs)
	dirty, err := fixture.repositories.Rollups.DirtyDays(t.Context())
	require.NoError(t, err)
	require.Empty(t, dirty, "the mark went with the rows it asked for")
}

// A mark set again while a pass computes stays: the pass clears only the mark it read.
func TestAMarkSetAgainMeanwhileStays(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	fixture.facts.RollUp(t.Context())
	fixture.record(t, "check", today.AddDate(0, 0, -3).Add(time.Hour), model.VerdictGreen)
	read, err := fixture.repositories.Rollups.DirtyDays(t.Context())
	require.NoError(t, err)
	require.Len(t, read, 1)
	fixture.record(t, "check", today.AddDate(0, 0, -3).Add(2*time.Hour), model.VerdictRed) // marks the day anew
	day := today.AddDate(0, 0, -3)
	require.NoError(t, fixture.repositories.Rollups.ReplaceDay(t.Context(), day, nil, nil, read))
	dirty, err := fixture.repositories.Rollups.DirtyDays(t.Context())
	require.NoError(t, err)
	require.Len(t, dirty, 1, "the later mark stays for the next pass")
}

// A day's rows moved into a staged partition are invisible to its pass; the attach marks the day,
// and the next pass computes it whole (B118).
func TestAStagedDaysAttachComputesItAgain(t *testing.T) {
	t.Parallel()
	fixture := newRollupFixture(t, time.Now(), 30) // the maintenance attaches the days of the real clock
	utcDay := time.Now().UTC().AddDate(0, 0, -2).Truncate(24 * time.Hour)
	fixture.record(t, "check", utcDay.Add(12*time.Hour), model.VerdictGreen) // its partition is not there yet: the default one holds it
	// the maintenance has staged the day and drained its rows out of the default partition, not attached it yet
	_, err := fixture.pool.Exec(t.Context(), "SELECT builder_facts_stage_day('run_facts', $1::date), builder_facts_drain_day('run_facts', $1::date, 100)", utcDay)
	require.NoError(t, err)
	fixture.facts.RollUp(t.Context())
	day := time.Date(utcDay.Year(), utcDay.Month(), utcDay.Day(), 0, 0, 0, 0, berlin)
	require.Zero(t, fixture.day(t, "", day).Runs, "the staged rows are not in run_facts")

	_, err = fixture.facts.Maintain(t.Context()) // seals, validates and attaches the day
	require.NoError(t, err)
	fixture.facts.RollUp(t.Context())
	require.Equal(t, 1, fixture.day(t, "", day).Runs, "the attach marked the day")
}

// The housekeeping's catch-up writes the facts of days long final; each marked its day, and the
// next pass computes it (B118).
func TestTheHousekeepingsCatchUpComputesItsDaysAgain(t *testing.T) {
	t.Parallel()
	fixture := newFactFixture(t)
	facts, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: fixture.repositories.Facts, Emitter: fixture.events, RetentionDays: 30,
		RollupRepository: fixture.repositories.Rollups, TimeZone: time.UTC,
	})
	require.NoError(t, err)
	facts.RollUp(t.Context()) // every day final, none with a run
	old := fixture.finished(t)
	_, err = fixture.pool.Exec(t.Context(), "UPDATE runs SET finished_at = finished_at - interval '20 days', created_at = created_at - interval '20 days' WHERE id = $1", old.ID)
	require.NoError(t, err)

	require.NoError(t, facts.Housekeep(t.Context()))
	facts.RollUp(t.Context())
	day := old.FinishedAt.UTC().AddDate(0, 0, -20).Truncate(24 * time.Hour)
	rollups, err := fixture.repositories.Rollups.Rollups(t.Context(), "", day, day)
	require.NoError(t, err)
	require.Len(t, rollups, 1)
	require.Equal(t, 1, rollups[0].Runs, "the day twenty days back counts the run the catch-up wrote")
}

// stuckSeconds is the gauge builder_rollup_stuck_day_seconds.
func (f *rollupFixture) stuckSeconds(t *testing.T) float64 {
	t.Helper()
	families, err := f.metrics.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == "builder_rollup_stuck_day_seconds" {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	require.Fail(t, "no builder_rollup_stuck_day_seconds")
	return 0
}

// refuseRollupsOf makes every write of a day's rollups fail, as a day that cannot be computed.
func (f *rollupFixture) refuseRollupsOf(t *testing.T, day time.Time) (allow func()) {
	t.Helper()
	_, err := f.pool.Exec(t.Context(), `CREATE FUNCTION test_refuse_day() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$`)
	require.NoError(t, err)
	_, err = f.pool.Exec(t.Context(), fmt.Sprintf(`CREATE TRIGGER refuse BEFORE INSERT ON run_rollups FOR EACH ROW WHEN (NEW.day = DATE '%s') EXECUTE FUNCTION test_refuse_day()`,
		day.Format(time.DateOnly)))
	require.NoError(t, err)
	return func() {
		_, err := f.pool.Exec(t.Context(), "DROP TRIGGER refuse ON run_rollups")
		require.NoError(t, err)
	}
}

// A pass cut off after the day of a late green, before the days after it: the next server computes
// them again, since the late fact's mark went only with today's transaction (B118). Without that,
// the green of 8 December would count the loop the late green ended a second time.
func TestAPassCutOffAfterADayComputesTheDaysAfterItOnTheNextStart(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	december := func(day, hour int) time.Time { return time.Date(2026, 12, day, hour, 0, 0, 0, berlin) }
	fixture.record(t, "check", december(5, 10), model.VerdictRed)
	fixture.record(t, "check", december(8, 10), model.VerdictGreen)
	fixture.record(t, "check", december(10, 9), model.VerdictGreen)
	fixture.facts.RollUp(t.Context())
	require.Equal(t, 1, fixture.day(t, "", december(8, 0)).FixLoops)
	require.Zero(t, fixture.stuckSeconds(t))

	fixture.record(t, "check", december(7, 10), model.VerdictGreen) // late: it ends the loop a day earlier
	allow := fixture.refuseRollupsOf(t, december(8, 0))
	fixture.facts.RollUp(t.Context())
	passes := fixture.events.Matching("name", "facts.roll_up")
	failed := passes[len(passes)-1]
	require.Equal(t, "failure", failed["outcome"])
	require.Equal(t, "2026-12-08", failed["rollups"].(map[string]any)["stuck_day"])
	require.Equal(t, 1, fixture.day(t, "", december(7, 0)).FixLoops, "the late green's day is committed")
	fixture.now = fixture.now.Add(time.Minute)
	require.Equal(t, 60.0, fixture.stuckSeconds(t), "the stuck day shows")
	dirty, err := fixture.repositories.Rollups.DirtyDays(t.Context())
	require.NoError(t, err)
	require.Len(t, dirty, 1, "the late fact's mark waits for the chain to reach today")

	allow()
	restarted, err := service.NewFactService(&service.FactServiceOptions{
		FactRepository: fixture.repositories.Facts, Emitter: fixture.events, RetentionDays: 7,
		RollupRepository: fixture.repositories.Rollups, TimeZone: berlin, Now: func() time.Time { return fixture.now },
	})
	require.NoError(t, err)
	restarted.RollUp(t.Context())
	require.Equal(t, 1, fixture.day(t, "", december(7, 0)).FixLoops)
	require.Zero(t, fixture.day(t, "", december(8, 0)).FixLoops, "the green of 8 December ends no loop any more")
	require.Zero(t, fixture.day(t, "", today).FixLoops)
	dirty, err = fixture.repositories.Rollups.DirtyDays(t.Context())
	require.NoError(t, err)
	require.Empty(t, dirty)
}

// A day that keeps failing stops every pass there, and the gauge counts from the first pass that
// failed until a pass reaches today: later days depend on its loop states, so none is published
// past it (B118). The mark's age does not start it: one transient failure starts at 0.
func TestADayThatKeepsFailingHoldsThePassesAndShows(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(12*time.Hour), 7)
	fixture.facts.RollUp(t.Context())
	fixture.record(t, "check", today.AddDate(0, 0, -3).Add(10*time.Hour), model.VerdictGreen)
	allow := fixture.refuseRollupsOf(t, today.AddDate(0, 0, -3))
	fixture.now = fixture.now.Add(time.Hour) // the mark is an hour old at the first failure
	fixture.facts.RollUp(t.Context())
	require.Zero(t, fixture.stuckSeconds(t), "counted from the failed pass, not from the mark")
	fixture.now = fixture.now.Add(10 * time.Minute)
	require.Equal(t, 600.0, fixture.stuckSeconds(t))
	fixture.record(t, "check", today.Add(13*time.Hour), model.VerdictGreen)
	fixture.facts.RollUp(t.Context())
	fixture.now = fixture.now.Add(5 * time.Minute)
	require.Equal(t, 900.0, fixture.stuckSeconds(t), "still from the first failed pass")
	require.Zero(t, fixture.day(t, "", today).Runs, "today waits behind the failing day")

	allow()
	fixture.facts.RollUp(t.Context())
	require.Zero(t, fixture.stuckSeconds(t))
	require.Equal(t, 1, fixture.day(t, "", today).Runs)
}

// A day of more facts than a page reads them all, a page at a time.
func TestADayOfMoreFactsThanAPageReadsThemAll(t *testing.T) {
	t.Parallel()
	today := time.Date(2026, 12, 10, 0, 0, 0, 0, berlin)
	fixture := newRollupFixture(t, today.Add(23*time.Hour), 7)
	rollups, err := repository.NewRollupRepository(&repository.RollupRepositoryOptions{Pool: fixture.pool, FactsPage: 3})
	require.NoError(t, err)
	for minute := range 10 {
		fixture.record(t, "check-"+strconv.Itoa(minute%2), today.Add(time.Hour+time.Duration(minute)*time.Minute), model.VerdictGreen)
	}
	facts, err := rollups.FactsOfDay(t.Context(), today, today.AddDate(0, 0, 1))
	require.NoError(t, err)
	require.Len(t, facts, 10)
	runs := map[uuid.UUID]bool{}
	for _, fact := range facts {
		runs[fact.RunID] = true
	}
	require.Len(t, runs, 10, "each once")
}

// A pass across a day whose midnight DST skips computes every day through today, today included,
// and clears its marks: Cairo's 24 April 2026 begins at 01:00 (B118).
func TestAPassAcrossASkippedMidnightReachesToday(t *testing.T) {
	t.Parallel()
	cairo, err := time.LoadLocation("Africa/Cairo")
	require.NoError(t, err)
	fixture := newRollupFixtureIn(t, time.Date(2026, 4, 26, 12, 0, 0, 0, cairo), 7, cairo)
	fixture.record(t, "check", time.Date(2026, 4, 23, 10, 0, 0, 0, cairo), model.VerdictRed)
	fixture.record(t, "check", time.Date(2026, 4, 24, 1, 30, 0, 0, cairo), model.VerdictRed) // the skipped day's first hour
	fixture.record(t, "check", time.Date(2026, 4, 25, 0, 30, 0, 0, cairo), model.VerdictRed) // the next day's first hour: the skipped day ends at its midnight
	fixture.record(t, "check", time.Date(2026, 4, 26, 9, 0, 0, 0, cairo), model.VerdictGreen)

	fixture.facts.RollUp(t.Context())
	require.EqualValues(t, 8, lastRollUp(t, fixture.events)["days"], "19 to 26 April, each once")
	for day, runs := range map[int]int{23: 1, 24: 1, 25: 1, 26: 1} {
		require.Equal(t, runs, fixture.dayOf(t, time.Date(2026, 4, day, 0, 0, 0, 0, time.UTC)).Runs, "%d April", day)
	}
	require.Equal(t, 1, fixture.dayOf(t, time.Date(2026, 4, 26, 0, 0, 0, 0, time.UTC)).FixLoops)
	dirty, err := fixture.repositories.Rollups.DirtyDays(t.Context())
	require.NoError(t, err)
	require.Empty(t, dirty, "today's transaction cleared the marks")
	require.Zero(t, fixture.stuckSeconds(t))

	fixture.facts.RollUp(t.Context())
	require.EqualValues(t, 1, lastRollUp(t, fixture.events)["days"], "today only")
}

// A day after which DST falls back at midnight lasts 25 hours and holds the runs of both of its
// last hours: Santiago's 4 April 2026 ends at 24:00 -03, which is 23:00 -04 (B118).
func TestADayOfTwentyFiveHoursHoldsItsRepeatedHour(t *testing.T) {
	t.Parallel()
	santiago, err := time.LoadLocation("America/Santiago")
	require.NoError(t, err)
	fixture := newRollupFixtureIn(t, time.Date(2026, 4, 5, 12, 0, 0, 0, santiago), 7, santiago)
	fixture.record(t, "check", time.Date(2026, 4, 5, 2, 30, 0, 0, time.UTC), model.VerdictGreen) // 23:30 -03, the first 23:30
	fixture.record(t, "check", time.Date(2026, 4, 5, 3, 30, 0, 0, time.UTC), model.VerdictGreen) // 23:30 -04, the second
	fixture.record(t, "check", time.Date(2026, 4, 5, 4, 30, 0, 0, time.UTC), model.VerdictGreen) // 00:30 -04 on 5 April

	fixture.facts.RollUp(t.Context())
	require.Equal(t, 2, fixture.dayOf(t, time.Date(2026, 4, 4, 0, 0, 0, 0, time.UTC)).Runs)
	require.Equal(t, 1, fixture.dayOf(t, time.Date(2026, 4, 5, 0, 0, 0, 0, time.UTC)).Runs)
	dirty, err := fixture.repositories.Rollups.DirtyDays(t.Context())
	require.NoError(t, err)
	require.Empty(t, dirty)
}

// dayOf is the rollup of every project of a date.
func (f *rollupFixture) dayOf(t *testing.T, date time.Time) model.RunRollup {
	t.Helper()
	return f.day(t, "", date)
}

// Days tile the timeline: where a fall back repeats midnight, the time between its first and its
// second occurrence belongs to the later date, also a run whose clock still read the earlier date
// (B118). Casey fell back from 02:00 +11 to 23:00 +08 on 5 March 2010: midnight came at 13:00 and
// again at 16:00 UTC, and a run at 23:30 +08 (15:30 UTC) counts on 5 March, not on 4 March.
func TestTheTimeBetweenARepeatedMidnightsOccurrencesBelongsToTheLaterDate(t *testing.T) {
	t.Parallel()
	casey, err := time.LoadLocation("Antarctica/Casey")
	require.NoError(t, err)
	fixture := newRollupFixtureIn(t, time.Date(2010, 3, 6, 12, 0, 0, 0, casey), 7, casey)
	fixture.record(t, "check", time.Date(2010, 3, 4, 15, 30, 0, 0, time.UTC), model.VerdictGreen)

	fixture.facts.RollUp(t.Context())
	runs := []int{
		fixture.dayOf(t, time.Date(2010, 3, 4, 0, 0, 0, 0, time.UTC)).Runs,
		fixture.dayOf(t, time.Date(2010, 3, 5, 0, 0, 0, 0, time.UTC)).Runs,
	}
	require.Equal(t, []int{0, 1}, runs)
}
