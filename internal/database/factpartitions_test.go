package database_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
)

// factMaintenance is one generation of run_facts' day maintenance as SQL: 00012's and 00028's
// functions for run_facts by name, or 00040's, which take the parent.
type factMaintenance struct {
	deleteExpired, daysDue, stage, drain, seal, validate, attach, expired, drop string
}

var (
	runFactsByName = factMaintenance{
		deleteExpired: "SELECT builder_run_facts_delete_expired($1::date, 2)",
		daysDue:       "SELECT day::text FROM builder_run_facts_days_due(2, $1::date) AS day",
		stage:         "SELECT builder_run_facts_stage_day($1::date)",
		drain:         "SELECT builder_run_facts_drain_day($1::date, 2)",
		seal:          "SELECT builder_run_facts_seal_day($1::date, 1000)",
		validate:      "SELECT builder_run_facts_validate_day($1::date)",
		attach:        "SELECT builder_run_facts_attach_day($1::date)",
		expired:       "SELECT name FROM builder_run_facts_expired($1::date, 10) AS name",
		drop:          "SELECT builder_run_facts_drop($1)",
	}
	runFactsByParent = factMaintenance{
		deleteExpired: "SELECT builder_facts_delete_expired('run_facts', $1::date, 2)",
		daysDue:       "SELECT day::text FROM builder_facts_days_due('run_facts', 2, $1::date) AS day",
		stage:         "SELECT builder_facts_stage_day('run_facts', $1::date)",
		drain:         "SELECT builder_facts_drain_day('run_facts', $1::date, 2)",
		seal:          "SELECT builder_facts_seal_day('run_facts', $1::date, 1000)",
		validate:      "SELECT builder_facts_validate_day('run_facts', $1::date)",
		attach:        "SELECT builder_facts_attach_day('run_facts', $1::date)",
		expired:       "SELECT name FROM builder_facts_expired('run_facts', $1::date, 10) AS name",
		drop:          "SELECT builder_facts_drop('run_facts', $1)",
	}
)

// The day maintenance taken from run_facts' own functions to the ones that take the parent (00040)
// leaves the same tables, rows, marks and CHECKs after the same steps on the same facts, and every
// step answers the same: deleting the default partition's expired rows (a fact on the retention's
// first day kept), the days due (a day drained empty and sealed is due by its mark alone), staging,
// draining in batches, sealing (its CHECK not valid until validated), validating, attaching, a row
// of a staged day rerouted into its table, a fact in both its staged day's table and the default
// partition read once through run_facts_all, and dropping the expired days (the table on the first
// day kept).
func TestTheFactMaintenanceByParentDoesWhatRunFactsOwnDid(t *testing.T) {
	t.Parallel()
	before := maintainSeededRunFacts(t, 37, runFactsByName)
	after := maintainSeededRunFacts(t, 0, runFactsByParent)
	require.Equal(t, before, after)
	require.Contains(t, before, "partition [run_facts_2", "the steps attached days")
	require.Contains(t, before, "staged [", "a day stays staged")
}

// maintainSeededRunFacts migrates a database to version (every migration for 0), writes the same
// facts and runs the same steps with steps' SQL, and answers what every step answered and what the
// tables hold, in a fixed order.
func maintainSeededRunFacts(t *testing.T, version int64, steps factMaintenance) string {
	t.Helper()
	ctx := t.Context()
	pool, err := database.NewPool(ctx, empty.Database(t), 4)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	if version > 0 {
		require.NoError(t, database.MigrateTo(ctx, pool, version))
	} else {
		require.NoError(t, database.Migrate(ctx, pool))
	}
	today := time.Now().UTC().Truncate(24 * time.Hour)
	day := func(ago int) string { return today.AddDate(0, 0, -ago).Format(time.DateOnly) }
	firstDay := day(30)
	var record strings.Builder
	answer := func(label, query string, arguments ...any) {
		rows, err := pool.Query(ctx, query, arguments...)
		require.NoError(t, err, label)
		defer rows.Close()
		for rows.Next() {
			values, err := rows.Values()
			require.NoError(t, err, label)
			fmt.Fprintf(&record, "%s %v\n", label, values)
		}
		require.NoError(t, rows.Err(), label)
	}
	fact := func(index int, finishedOn string) {
		_, err := pool.Exec(ctx, `INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by,
			verdict, replayed, verdict_milliseconds) VALUES ($1, $2::date, $2::date + time '12:00', $3, 'builder', 'check', 'check', $3, 'green', false, $4)`,
			uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprint(index))), finishedOn, uuid.NewSHA1(uuid.NameSpaceOID, []byte("project")), index)
		require.NoError(t, err)
	}
	for index := range 5 {
		fact(index, day(5)) // caught by the default partition: no table of the day yet
	}
	for index := range 3 {
		fact(10+index, day(40)) // past the retention
	}
	fact(20, day(3))
	fact(60, firstDay) // on the retention's first day: kept

	answer("deleted", steps.deleteExpired, firstDay)
	answer("deleted", steps.deleteExpired, firstDay)
	answer("due", steps.daysDue, firstDay)
	for _, attached := range []string{day(5), day(3)} {
		answer("stage", steps.stage, attached)
		for range 4 {
			answer("drain", steps.drain, attached)
		}
		answer("seal", steps.seal, attached)
		answer("validate", steps.validate, attached)
		answer("attach", steps.attach, attached)
	}
	fact(21, day(5)) // into its partition now
	// a day drained empty and sealed, not attached: due by its mark alone, its CHECK not valid yet
	fact(50, day(4))
	answer("stage", steps.stage, day(4))
	for range 2 {
		answer("drain", steps.drain, day(4))
	}
	answer("seal", steps.seal, day(4))
	answer("sealed", `SELECT conname::text, convalidated FROM pg_constraint WHERE conrelid = 'run_facts_default'::regclass AND contype = 'c'
		AND conname LIKE 'run\_facts\_default\_not\_%' ORDER BY 1`)
	// a day staged and not attached: a row written meanwhile goes to its table, not the default partition
	fact(30, day(2))
	answer("stage", steps.stage, day(2))
	fact(31, day(2))
	// written again while its first copy is still in the default partition: rerouted, so in both
	// places, and read once
	fact(30, day(2))
	answer("due", steps.daysDue, firstDay)
	// a day past the retention whose table exists goes
	fact(40, day(35))
	answer("stage", steps.stage, day(35))
	answer("stage", steps.stage, firstDay) // a table on the retention's first day: kept
	answer("expired", steps.expired, firstDay)
	var expired []string
	require.NoError(t, pool.QueryRow(ctx, "SELECT coalesce(array_agg(name ORDER BY name), '{}') FROM ("+steps.expired+") AS expired", firstDay).Scan(&expired))
	for _, partition := range expired {
		answer("drop", steps.drop, partition)
	}

	answer("partition", `SELECT child.relname::text, pg_get_expr(child.relpartbound, child.oid) FROM pg_inherits
		JOIN pg_class AS child ON child.oid = pg_inherits.inhrelid WHERE inhparent = 'run_facts'::regclass ORDER BY 1`)
	answer("table", `SELECT relname::text, relkind::text FROM pg_class WHERE relname LIKE 'run\_facts\_%' AND relkind IN ('r', 'p') ORDER BY 1`)
	answer("row", `SELECT tableoid::regclass::text, finished_on::text, verdict_milliseconds FROM run_facts ORDER BY 3`)
	answer("staged", `SELECT day::text FROM run_facts_staged ORDER BY 1`)
	answer("staged table", `SELECT finished_on::text, verdict_milliseconds FROM `+stagedTable(ctx, t, pool, day(2))+` ORDER BY 2`)
	answer("all", `SELECT finished_on::text, verdict_milliseconds FROM run_facts_all ORDER BY 2`)
	answer("check", `SELECT conname::text, convalidated FROM pg_constraint WHERE conrelid = 'run_facts_default'::regclass AND contype = 'c' ORDER BY 1`)
	return record.String()
}

// A day staged before the upgrade goes on after it where it stood (00040): at version 39 the old
// functions stage day A and drain part of it, a row of A is rerouted by the old trigger, and day B
// is staged, drained and sealed; after the upgrade a row of A is rerouted by the new trigger, and
// the new functions finish both. Every row is in its day's partition, none in the default
// partition, and no mark is left.
func TestADayStagedBeforeTheUpgradeGoesOnAfterIt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pool, err := database.NewPool(ctx, empty.Database(t), 4)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, database.MigrateTo(ctx, pool, 39))
	today := time.Now().UTC().Truncate(24 * time.Hour)
	dayA, dayB := today.AddDate(0, 0, -5).Format(time.DateOnly), today.AddDate(0, 0, -4).Format(time.DateOnly)
	exec := func(query string, arguments ...any) {
		_, err := pool.Exec(ctx, query, arguments...)
		require.NoError(t, err, query)
	}
	fact := func(day string) {
		exec(`INSERT INTO run_facts (run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed,
			verdict_milliseconds) VALUES (gen_random_uuid(), $1::date, $1::date + time '12:00', gen_random_uuid(), 'builder', 'check', 'check',
			gen_random_uuid(), 'green', false, 1)`, day)
	}
	for range 5 {
		fact(dayA)
		fact(dayB)
	}
	exec(runFactsByName.stage, dayA)
	exec(runFactsByName.drain, dayA) // two of its five rows
	fact(dayA)                       // rerouted by the old trigger
	exec(runFactsByName.stage, dayB)
	for range 3 {
		exec(runFactsByName.drain, dayB)
	}
	var sealed bool
	require.NoError(t, pool.QueryRow(ctx, runFactsByName.seal, dayB).Scan(&sealed))
	require.True(t, sealed)

	require.NoError(t, database.Migrate(ctx, pool))
	fact(dayA) // rerouted by the new trigger
	for range 3 {
		exec(runFactsByParent.drain, dayA)
	}
	require.NoError(t, pool.QueryRow(ctx, runFactsByParent.seal, dayA).Scan(&sealed))
	require.True(t, sealed)
	for _, day := range []string{dayA, dayB} {
		exec(runFactsByParent.validate, day)
		exec(runFactsByParent.attach, day)
	}

	count := func(query string, arguments ...any) int {
		var counted int
		require.NoError(t, pool.QueryRow(ctx, query, arguments...).Scan(&counted), query)
		return counted
	}
	partitionOf := func(day string) string { return "run_facts_" + strings.ReplaceAll(day, "-", "") }
	require.Equal(t, 7, count("SELECT count(*) FROM "+partitionOf(dayA)), "five, one rerouted before and one after the upgrade")
	require.Equal(t, 5, count("SELECT count(*) FROM "+partitionOf(dayB)))
	require.Zero(t, count("SELECT count(*) FROM run_facts_default"))
	require.Zero(t, count("SELECT count(*) FROM run_facts_staged"), "no mark left")
	require.Equal(t, 2, count(`SELECT count(*) FROM pg_inherits WHERE inhparent = 'run_facts'::regclass AND inhrelid IN ($1::regclass, $2::regclass)`,
		partitionOf(dayA), partitionOf(dayB)), "both attached")
	require.Equal(t, 12, count("SELECT count(*) FROM run_facts_all"))
}

// stagedTable names the table of a staged day, checked to exist.
func stagedTable(ctx context.Context, t *testing.T, pool *pgxpool.Pool, day string) string {
	t.Helper()
	name := "run_facts_" + strings.ReplaceAll(day, "-", "")
	var exists bool
	require.NoError(t, pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", name).Scan(&exists))
	require.True(t, exists, name)
	return name
}
