package repository

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// missingFactsPage bounds one read of the finished runs without a fact.
const missingFactsPage = 500

// FactRepository writes the fact records of finished runs (design B41) into run_facts, one
// partition per UTC day, and keeps its partitions.
type FactRepository struct {
	pool *pgxpool.Pool
}

// FactRepositoryOptions are the dependencies of a FactRepository.
type FactRepositoryOptions struct {
	Pool *pgxpool.Pool // required
}

// NewFactRepository fails without the pool.
func NewFactRepository(options *FactRepositoryOptions) (*FactRepository, error) {
	if options == nil || options.Pool == nil {
		return nil, errors.New("fact repository: Pool is required")
	}
	return &FactRepository{pool: options.Pool}, nil
}

// Record writes the facts of the finished runs among runs in one transaction (B5, B81): each run's
// fact, and with it the facts of its decided unit attempts (units, by run; none for a run without)
// and of their executed tests, so a run fact always comes with its units' facts (B129). A run that
// is not finished gets none, a fact that exists stays. It answers how many runs were finished.
func (r *FactRepository) Record(ctx context.Context, runs []model.Run, units map[uuid.UUID][]model.UnitAttemptFact) (int, error) {
	facts := make([]sqlc.InsertRunFactParams, 0, len(runs))
	var attempts []sqlc.InsertUnitAttemptFactParams
	tests := sqlc.InsertTestFactsParams{}
	for _, run := range runs {
		if run.State == model.RunStateFinished && run.FinishedAt != nil {
			fact := toFact(run)
			facts = append(facts, fact)
			for _, attempt := range units[run.ID] {
				attempt = withRecordableTests(attempt)
				attempts = append(attempts, toUnitAttemptFact(fact, attempt))
				addTestFacts(&tests, fact, attempt)
			}
		}
	}
	if len(facts) == 0 {
		return 0, nil
	}
	// One transaction (B81): its commit runs on database.CommitContext, and one without an answer
	// is a loss of unknown outcome the leadership settles; every statement's failure and the
	// batch's own (a connection lost after the last statement) fail the write.
	err := database.InTransaction(ctx, r.pool, func(transaction pgx.Tx) error {
		var failures []error
		results := sqlc.New(transaction).InsertRunFact(ctx, facts)
		results.Exec(func(_ int, err error) {
			if err != nil {
				failures = append(failures, err)
			}
		})
		if err := errors.Join(append(failures, results.Close())...); err != nil {
			return err
		}
		if err := recordUnits(ctx, sqlc.New(transaction), attempts, tests); err != nil {
			return err
		}
		// the Insights rollups of these days are due again, marked with the facts (B118)
		return sqlc.New(transaction).MarkRollupDaysDirty(ctx, factDays(facts))
	})
	if err != nil {
		return 0, fmt.Errorf("record %d run facts: %w", len(facts), err)
	}
	return len(facts), nil
}

// Missing answers runs that finished since then without a fact, at most a page of them, oldest
// first, after the run after (a zero run for the first page).
func (r *FactRepository) Missing(ctx context.Context, since time.Time, after model.Run) ([]model.Run, error) {
	afterFinishedAt := since
	if after.FinishedAt != nil {
		afterFinishedAt = *after.FinishedAt
	}
	rows, err := sqlc.New(r.pool).ListRunsWithoutFacts(ctx, sqlc.ListRunsWithoutFactsParams{
		Since: since, AfterFinishedAt: afterFinishedAt, AfterID: after.ID, Maximum: missingFactsPage,
	})
	if err != nil {
		return nil, fmt.Errorf("runs without facts since %s: %w", since.Format(time.RFC3339), err)
	}
	runs := make([]model.Run, 0, len(rows))
	for _, row := range rows {
		runs = append(runs, *toRun(row.Run, row.Project, nil)) // the files' state matters to neither facts nor figures
	}
	return runs, nil
}

// FactTable is a fact table of B41, a parent partitioned by UTC day whose partitions Maintain keeps
// (00012, 00040): its default partition <table>_default, its staged days <table>_staged, a day's
// table <table>_YYYYMMDD.
type FactTable string

// RunFacts is the fact table of finished runs.
const RunFacts FactTable = "run_facts"

// The bounds of one maintenance step: its statement and its waits for a lock, so a step never
// queues every fact write behind a long reader of run_facts.
const (
	maintenanceStatementTimeout = "60s"
	maintenanceLockTimeout      = "5s"
)

// MaintenancePolicy bounds a maintenance of the run facts: the days ahead it creates, the first
// UTC day it keeps (model.RetainedAt's FirstPartition), the expired days it drops at most per
// run, and the rows one step moves or deletes.
type MaintenancePolicy struct {
	DaysAhead, MaximumDrops, BatchSize int
	FirstDay                           time.Time
}

// Maintain keeps table's partitions: it deletes the default partition's expired rows, attaches the partitions of today, the
// days ahead and every day whose rows the default partition caught (moved into the day's table
// first), and drops at most MaximumDrops days past the retention. Every step is a transaction of
// its own of at most BatchSize rows, each committed, so a maintenance cut off at any point resumes
// where it stopped; a day that fails keeps the others going, and the answer joins the failures.
// One maintenance runs at a time (a session's advisory lock): it answers false at once when
// another holds it.
func (r *FactRepository) Maintain(ctx context.Context, table FactTable, policy MaintenancePolicy) (bool, error) {
	if !factTables[table] {
		return false, fmt.Errorf("maintain %q: not a fact table", table)
	}
	connection, err := r.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("maintain %s: %w", table, err)
	}
	defer connection.Release()
	var locked bool
	if err := connection.QueryRow(ctx, "SELECT pg_try_advisory_lock(hashtext('"+table.maintenanceLock()+"'))").Scan(&locked); err != nil {
		return false, fmt.Errorf("maintain %s: %w", table, err)
	}
	if !locked {
		return false, nil
	}
	defer unlockMaintenance(ctx, connection, table)
	if err := maintainSteps(ctx, connection.Conn(), table, policy); err != nil {
		return false, fmt.Errorf("maintain %s: %w", table, err)
	}
	return true, nil
}

// UnitAttemptFacts and TestFacts are the fact tables of a units run's units and tests (B129).
const (
	UnitAttemptFacts FactTable = "unit_attempt_facts"
	TestFacts        FactTable = "test_facts"
)

// FactTables are the fact tables Maintain keeps, run_facts first.
var FactTables = []FactTable{RunFacts, UnitAttemptFacts, TestFacts}

// factTables are the fact tables Maintain keeps; any other FactTable is refused before its name goes
// into SQL.
var factTables = map[FactTable]bool{RunFacts: true, UnitAttemptFacts: true, TestFacts: true}

// maintenanceLock names the session lock of one table's maintenance: builder_run_facts_maintain
// for run_facts, as before 00040. Lock and unlock write it into their SQL as a literal, as they did
// before (the table is one of factTables): a query without arguments goes out as one simple query,
// which the database runs on receipt even when its answer stalls; with an argument pgx prepares it
// first, and a stalled prepare never runs the unlock, which leaves the lock to the session's
// asynchronous close, after Maintain returned.
func (t FactTable) maintenanceLock() string { return "builder_" + string(t) + "_maintain" }

// unlockTimeout bounds the maintenance's unlock and, when that fails, the close of its session:
// neither waits for the caller's cancel, and neither may hold up the start or the stop (B81,
// LAY-003).
var unlockTimeout = 5 * time.Second

// unlockMaintenance releases the maintenance's session lock within unlockTimeout. An unlock that
// fails or runs out of time closes the session instead, which ends the lock with it; Maintain's
// release then hands the closed connection back, and the pool destroys it, with its BeforeClose
// (the leadership forgets the session). A connection that is closed already, by a cut of the
// caller's or by a loss a statement told of, took its lock with it: a statement on it would only be
// reported as another lost session.
func unlockMaintenance(ctx context.Context, connection *pgxpool.Conn, table FactTable) {
	if connection.Conn().IsClosed() {
		return
	}
	unlocking, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
	defer cancel()
	if _, err := connection.Exec(unlocking, "SELECT pg_advisory_unlock(hashtext('"+table.maintenanceLock()+"'))"); err == nil {
		return
	}
	closing, cancelClose := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
	defer cancelClose()
	_ = connection.Conn().Close(closing) // the lock ends with the session
}

func maintainSteps(ctx context.Context, connection *pgx.Conn, table FactTable, policy MaintenancePolicy) error {
	parent, retention, batch := string(table), dateOf(policy.FirstDay), int32(policy.BatchSize) //nolint:gosec // G115: the batch is a constant
	// Expired rows never arrive anew (none is written for a day past the retention), so it ends.
	if err := inBatches(ctx, connection, batch, unboundedBatches, func(queries *sqlc.Queries) (int32, error) {
		return queries.DeleteExpiredDefaultFacts(ctx, sqlc.DeleteExpiredDefaultFactsParams{Parent: parent, FirstDay: retention, BatchSize: batch})
	}); err != nil {
		return fmt.Errorf("delete the expired rows of the default partition: %w", err)
	}
	days, err := sqlc.New(connection).FactDaysDue(ctx, sqlc.FactDaysDueParams{Parent: parent, DaysAhead: int32(policy.DaysAhead), FirstDay: retention}) //nolint:gosec // G115: a week
	if err != nil {
		return err
	}
	var failures []error
	for _, day := range days {
		if err := attachDay(ctx, connection, table, day, batch); err != nil {
			failures = append(failures, fmt.Errorf("the day %s: %w", day.Time.Format(time.DateOnly), err))
		}
	}
	expired, err := sqlc.New(connection).ExpiredFactPartitions(ctx, sqlc.ExpiredFactPartitionsParams{
		Parent: parent, FirstDay: retention, MaximumDrops: int32(policy.MaximumDrops), //nolint:gosec // G115: a week
	})
	if err != nil {
		return errors.Join(append(failures, err)...)
	}
	for _, partition := range expired {
		if err := step(ctx, connection, func(queries *sqlc.Queries) error {
			return queries.DropFactPartition(ctx, sqlc.DropFactPartitionParams{Parent: parent, Partition: partition})
		}); err != nil {
			failures = append(failures, fmt.Errorf("drop %s: %w", partition, err))
		}
	}
	return errors.Join(failures...)
}

// The final handoff of a staged day: the seal takes at most sealRows rows of it from the default
// partition under its short lock; with more left, the batches run again, at most sealAttempts
// times a maintenance (rows of a staged day no longer arrive there, so one round is the rule).
const (
	sealRows     = 1000
	sealAttempts = 3
)

// attachDay stages the day, drains its rows out of the default partition in batches, seals and
// validates it, then attaches it: each step a transaction of its own (the migration's comment
// says what each holds).
func attachDay(ctx context.Context, connection *pgx.Conn, table FactTable, day pgtype.Date, batch int32) error {
	parent := string(table)
	if err := step(ctx, connection, func(queries *sqlc.Queries) error {
		return queries.StageFactDay(ctx, sqlc.StageFactDayParams{Parent: parent, Day: day})
	}); err != nil {
		return err
	}
	sealed := false
	for range sealAttempts {
		held, err := sqlc.New(connection).CountDefaultFactDay(ctx, sqlc.CountDefaultFactDayParams{Parent: parent, Day: day})
		if err != nil {
			return err
		}
		if err := inBatches(ctx, connection, batch, held/batch+1, func(queries *sqlc.Queries) (int32, error) {
			return queries.DrainFactDay(ctx, sqlc.DrainFactDayParams{Parent: parent, Day: day, BatchSize: batch})
		}); err != nil {
			return err
		}
		if err := step(ctx, connection, func(queries *sqlc.Queries) error {
			var err error
			sealed, err = queries.SealFactDay(ctx, sqlc.SealFactDayParams{Parent: parent, Day: day, SealRows: sealRows})
			return err
		}); err != nil {
			return err
		}
		if sealed {
			break
		}
	}
	if !sealed {
		return fmt.Errorf("the default partition still holds over %d rows of the day; the next maintenance goes on", sealRows)
	}
	if err := step(ctx, connection, func(queries *sqlc.Queries) error {
		return queries.ValidateFactDay(ctx, sqlc.ValidateFactDayParams{Parent: parent, Day: day})
	}); err != nil {
		return err
	}
	return step(ctx, connection, func(queries *sqlc.Queries) error {
		if err := queries.AttachFactDay(ctx, sqlc.AttachFactDayParams{Parent: parent, Day: day}); err != nil {
			return err
		}
		if table != RunFacts {
			return nil
		}
		// the day's rows were invisible while staged: its Insights rollups are due again (B118)
		return queries.MarkRollupDaysDirty(ctx, []pgtype.Date{day})
	})
}

// factDays are the UTC days (partitions) of facts, each once.
func factDays(facts []sqlc.InsertRunFactParams) []pgtype.Date {
	seen := map[pgtype.Date]bool{}
	days := make([]pgtype.Date, 0, 1)
	for _, fact := range facts {
		day := dateOf(fact.FinishedOn.Time)
		if !seen[day] {
			seen[day] = true
			days = append(days, day)
		}
	}
	return days
}

// unboundedBatches lets inBatches run until a step takes fewer rows than a batch.
const unboundedBatches = math.MaxInt32

// inBatches runs work, a step each, until a step takes fewer rows than a batch or after most steps.
func inBatches(ctx context.Context, connection *pgx.Conn, batch, most int32, work func(queries *sqlc.Queries) (int32, error)) error {
	for range most {
		var taken int32
		if err := step(ctx, connection, func(queries *sqlc.Queries) error {
			var err error
			taken, err = work(queries)
			return err
		}); err != nil {
			return err
		}
		if taken < batch {
			return nil
		}
	}
	return nil
}

// step runs one maintenance step in a transaction of its own with bounded waits; it commits on
// database.CommitContext (B81).
func step(ctx context.Context, connection *pgx.Conn, work func(queries *sqlc.Queries) error) error {
	return database.InTransaction(ctx, connection, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(ctx, "SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true)",
			maintenanceStatementTimeout, maintenanceLockTimeout); err != nil {
			return err
		}
		return work(sqlc.New(transaction))
	})
}

// toFact is the fact of a finished run: its dimensions and the measures of its stages.
func toFact(run model.Run) sqlc.InsertRunFactParams {
	finishedAt := *run.FinishedAt
	fact := sqlc.InsertRunFactParams{
		RunID: run.ID, FinishedOn: pgtype.Date{Time: finishedAt.UTC(), Valid: true}, FinishedAt: finishedAt,
		ProjectID: run.ProjectID, Project: run.Project, Recipe: run.Recipe.Name, Kind: string(run.Recipe.Kind),
		ParentRun: run.ParentRun, RequestedBy: run.RequestedBy, Verdict: string(run.Verdict), Replayed: run.AnsweredFrom != nil, AnsweredFrom: run.AnsweredFrom,
		ImageDigest: optionalText(run.ImageDigest), ServerVersion: optionalText(run.ServerVersion),
		PackBytes: run.Stages.PackBytes, PackObjects: run.Stages.PackObjects,
		CheckoutFiles: run.Stages.CheckoutFiles, CheckoutBytes: run.Stages.CheckoutBytes, LogBytes: run.Stages.LogBytes,
	}
	if run.SavedSeconds != nil {
		fact.SavedSeconds = new(int64(*run.SavedSeconds))
	}
	measures := map[model.Stage]**int64{
		model.StageRequest: &fact.RequestMilliseconds, model.StagePush: &fact.PushMilliseconds, model.StageIntake: &fact.IntakeMilliseconds,
		model.StageQueue: &fact.QueueMilliseconds, model.StageSlot: &fact.SlotMilliseconds, model.StageCheckout: &fact.CheckoutMilliseconds,
		model.StagePrepare: &fact.PrepareMilliseconds, model.StageImage: &fact.ImageMilliseconds, model.StageNetwork: &fact.NetworkMilliseconds,
		model.StageContainer: &fact.ContainerMilliseconds, model.StageEvents: &fact.EventsMilliseconds, model.StageStart: &fact.StartMilliseconds,
		model.StageLaunch: &fact.LaunchMilliseconds, model.StageCommand: &fact.CommandMilliseconds, model.StageRemove: &fact.RemoveMilliseconds,
		model.StageRecord: &fact.RecordMilliseconds, model.StageAssign: &fact.AssignMilliseconds,
		model.StageDeliver: &fact.DeliverMilliseconds, model.StageReport: &fact.ReportMilliseconds,
	}
	var unkept time.Duration // an agent's own stages without a column of the facts yet (W11 adds them)
	for _, stage := range run.StageDurations() {
		if stage.Stage == model.StageTimeToVerdict {
			fact.VerdictMilliseconds = stage.Duration.Milliseconds()
			continue
		}
		if run.Split() {
			continue // its parts' stages count; its own are not a run's (B118, B138)
		}
		if into, kept := measures[stage.Stage]; kept {
			*into = new(stage.Duration.Milliseconds())
		} else {
			unkept += stage.Duration
		}
	}
	if fact.ReportMilliseconds != nil && unkept > 0 { // until W11: the stages still sum to the time to verdict (B99)
		fact.ReportMilliseconds = new(*fact.ReportMilliseconds + unkept.Milliseconds())
	}
	return fact
}
