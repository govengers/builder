package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
	"github.com/govengers/builder/internal/units"
)

// RunUnitRepository stores the unit attempts of units runs: their place in their run's queue and
// their decisions. Builder writes them on its own, so its writes are not audited. Every method
// joins the caller's transaction in ctx: a unit moves together with its assignment (B123).
type RunUnitRepository struct {
	transactions transactions
}

// RunUnitRepositoryOptions are the dependencies of a RunUnitRepository.
type RunUnitRepositoryOptions struct {
	Pool *pgxpool.Pool // required
}

// NewRunUnitRepository fails without the pool.
func NewRunUnitRepository(options *RunUnitRepositoryOptions) (*RunUnitRepository, error) {
	if options == nil || options.Pool == nil {
		return nil, errors.New("run unit repository: Pool is required")
	}
	return &RunUnitRepository{transactions: transactions{pool: options.Pool}}, nil
}

// write runs work in the caller's transaction; without one it opens its own.
func (r *RunUnitRepository) write(ctx context.Context, work func(queries *sqlc.Queries) error) error {
	if transaction := postgresadapter.TransactionFrom(ctx); transaction != nil {
		return work(sqlc.New(transaction))
	}
	return database.InTransaction(ctx, r.transactions.pool, func(transaction pgx.Tx) error { return work(sqlc.New(transaction)) })
}

func (r *RunUnitRepository) read(ctx context.Context) *sqlc.Queries {
	return sqlc.New(r.transactions.database(ctx))
}

// Contradicts records that a red attempt contradicts the stored green of green (B160).
func (r *RunUnitRepository) Contradicts(ctx context.Context, unit model.RunUnit, green uuid.UUID) error {
	err := r.write(ctx, func(queries *sqlc.Queries) error {
		return queries.SetRunUnitContradiction(ctx, sqlc.SetRunUnitContradictionParams{
			RunID: unit.Run, Unit: unit.Unit, Attempt: int64(unit.Attempt), ContradictedRun: &green,
		})
	})
	if err != nil {
		return fmt.Errorf("record the contradiction of unit %s: %w", unit.Unit, mapError(err))
	}
	return nil
}

// Insert writes unit attempts, each queued or decided at once, all or none. One that exists is
// model.ErrConflict, one of a state or content the table refuses model.ErrInvalid.
func (r *RunUnitRepository) Insert(ctx context.Context, attempts []model.RunUnit) error {
	err := r.write(ctx, func(queries *sqlc.Queries) error { return insertRunUnits(ctx, queries, attempts) })
	if err != nil {
		return fmt.Errorf("insert %d unit attempts: %w", len(attempts), mapError(err))
	}
	return nil
}

func insertRunUnits(ctx context.Context, queries *sqlc.Queries, attempts []model.RunUnit) error {
	rows := make([]sqlc.InsertRunUnitParams, 0, len(attempts))
	for _, attempt := range attempts {
		columns, err := columnsOf(attempt)
		if err != nil {
			return err
		}
		row := sqlc.InsertRunUnitParams{
			RunID: attempt.Run, Unit: attempt.Unit, Attempt: int64(attempt.Attempt), Directory: attempt.Directory,
			ProjectID: attempt.Project, Recipe: attempt.Recipe, Rank: int64(attempt.Rank), State: string(attempt.State),
			Outcome: columns.Outcome, Source: columns.Source, Notice: columns.Notice,
			ReplayedRun: columns.ReplayedRun, ReplayedUnit: columns.ReplayedUnit, ReplayedAttempt: columns.ReplayedAttempt,
			FullKey: columns.FullKey, DurationMs: columns.DurationMs, Tests: columns.Tests, Log: columns.Log, Summary: columns.Summary,
		}
		if binary := attempt.Binary; binary != nil {
			row.BinaryIndex, row.BinarySha256 = new(int64(binary.Index)), binary.SHA256[:]
		}
		rows = append(rows, row)
	}
	if len(rows) > 0 { // the run's log is owed from its first unit on (B128)
		if err := queries.OweRunUnitLog(ctx, rows[0].RunID); err != nil {
			return err
		}
	}
	var failed error
	queries.InsertRunUnit(ctx, rows).Exec(func(index int, err error) {
		if err != nil && failed == nil {
			failed = fmt.Errorf("unit %s, attempt %d: %w", rows[index].Unit, rows[index].Attempt, err)
		}
	})
	return failed
}

// Move writes what move decides of a unit attempt, only while the attempt is as move saw it: a
// move that lost a race is decided again on what stands now, so move refuses what it no longer
// applies to; one that lost it to a lost agent is model.ErrConflict, since the holding it saw is
// gone even where the same assignment holds the unit again. A decided or cancelled attempt takes
// no move. It answers the attempt as written.
func (r *RunUnitRepository) Move(
	ctx context.Context, run uuid.UUID, unit string, attempt int, move func(model.RunUnit) (model.RunUnit, error),
) (*model.RunUnit, error) {
	var moved *model.RunUnit
	err := r.write(ctx, func(queries *sqlc.Queries) error {
		var err error
		moved, err = moveRunUnit(ctx, queries, sqlc.GetRunUnitParams{RunID: run, Unit: unit, Attempt: int64(attempt)}, move)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("move unit %s of run %s, attempt %d: %w", unit, run, attempt, mapError(err))
	}
	return moved, nil
}

// moveRunUnit is Move inside a transaction. It ends: a lost race means the attempt went on, and
// without a requeue it cannot go on for ever.
func moveRunUnit(
	ctx context.Context, queries *sqlc.Queries, key sqlc.GetRunUnitParams, move func(model.RunUnit) (model.RunUnit, error),
) (*model.RunUnit, error) {
	seen := int64(-1)
	for {
		row, err := queries.GetRunUnit(ctx, key)
		if err != nil {
			return nil, err
		}
		if state := model.RunUnitState(row.State); state == model.UnitDecided || state == model.UnitCancelled ||
			(seen >= 0 && row.Requeues != seen) {
			return nil, fmt.Errorf("it is %s after %d lost agents: %w", state, row.Requeues, model.ErrConflict)
		}
		seen = row.Requeues
		current, err := toRunUnit(row)
		if err != nil {
			return nil, err
		}
		next, err := move(current)
		if err != nil {
			return nil, err
		}
		columns, err := columnsOf(next)
		if err != nil {
			return nil, err
		}
		columns.RunID, columns.Unit, columns.Attempt = key.RunID, key.Unit, key.Attempt
		columns.ExpectedState, columns.ExpectedRequeues = row.State, row.Requeues
		written, err := queries.MoveRunUnit(ctx, columns)
		if err != nil {
			return nil, err
		}
		if written == 0 {
			continue
		}
		// read back for the database's clock
		row, err = queries.GetRunUnit(ctx, key)
		if err != nil {
			return nil, err
		}
		stored, err := toRunUnit(row)
		return &stored, err
	}
}

// ByAssignment is the unit attempt assignment holds or held, model.ErrNotFound without one.
func (r *RunUnitRepository) ByAssignment(ctx context.Context, assignment uuid.UUID) (*model.RunUnit, error) {
	row, err := r.read(ctx).GetRunUnitByAssignment(ctx, &assignment)
	if err != nil {
		return nil, fmt.Errorf("get the unit of assignment %s: %w", assignment, mapError(err))
	}
	unit, err := toRunUnit(row)
	if err != nil {
		return nil, fmt.Errorf("get the unit of assignment %s: %w", assignment, err)
	}
	return &unit, nil
}

// runUnitsPage is how many attempts OfRun reads at once: a run's 2 500 units, retried up to ten
// times (B125), are more than one.
const runUnitsPage = 10000

// OfRun are all of a run's unit attempts, ordered by unit and attempt.
func (r *RunUnitRepository) OfRun(ctx context.Context, run uuid.UUID) ([]model.RunUnit, error) {
	var rows []sqlc.RunUnit
	page := sqlc.ListRunUnitsParams{RunID: run, Maximum: runUnitsPage}
	for {
		read, err := r.read(ctx).ListRunUnits(ctx, page)
		if err != nil {
			return nil, fmt.Errorf("list the units of run %s: %w", run, mapError(err))
		}
		rows = append(rows, read...)
		if len(read) < runUnitsPage {
			return toRunUnits(rows)
		}
		page.AfterUnit, page.AfterAttempt = read[len(read)-1].Unit, read[len(read)-1].Attempt
	}
}

// Queued is a page of at most maximum waiting units of run in the order of their ranks, after
// the unit the page before ended with.
func (r *RunUnitRepository) Queued(ctx context.Context, run uuid.UUID, after *model.RunUnit, maximum int) ([]model.RunUnit, error) {
	parameters := sqlc.ListQueuedRunUnitsParams{RunID: run, AfterRank: -1, Maximum: int32(maximum)} //nolint:gosec // G115: the caller's page
	if after != nil {
		parameters.AfterRank, parameters.AfterUnit, parameters.AfterAttempt = int64(after.Rank), after.Unit, int64(after.Attempt)
	}
	rows, err := r.read(ctx).ListQueuedRunUnits(ctx, parameters)
	if err != nil {
		return nil, fmt.Errorf("list the waiting units of run %s: %w", run, mapError(err))
	}
	return toRunUnits(rows)
}

// Waiting answers what the named units runs have waiting for a slot, by project.
func (r *RunUnitRepository) Waiting(ctx context.Context, runs []uuid.UUID) ([]model.WaitingUnits, error) {
	rows, err := r.read(ctx).ListWaitingUnits(ctx, runs)
	if err != nil {
		return nil, fmt.Errorf("list the waiting units: %w", mapError(err))
	}
	waiting := make([]model.WaitingUnits, len(rows))
	for index, row := range rows {
		waiting[index] = model.WaitingUnits{Project: row.ProjectID, Units: int(row.Units), Since: row.Since}
	}
	return waiting, nil
}

// ToHandOut answers which of runs a hand-out takes units of, in their order: at most free runs of
// each project of quota, by the time they were queued, a run with a red unit as if queued
// redPenalty later.
func (r *RunUnitRepository) ToHandOut(ctx context.Context, runs []uuid.UUID, quota map[uuid.UUID]int, redPenalty time.Duration) ([]uuid.UUID, error) {
	parameters := sqlc.ListRunsToHandOutParams{Runs: runs, RedPenaltySeconds: redPenalty.Seconds()}
	for project, free := range quota {
		parameters.Projects, parameters.Free = append(parameters.Projects, project), append(parameters.Free, int64(free))
	}
	found, err := r.read(ctx).ListRunsToHandOut(ctx, parameters)
	if err != nil {
		return nil, fmt.Errorf("list the runs to hand units out of: %w", mapError(err))
	}
	return found, nil
}

// unitHistoryAttempts are the executed attempts a unit's estimate is the median of (B124).
const unitHistoryAttempts = 10

// Histories answers what each of the units of run's recipe did before.
func (r *RunUnitRepository) Histories(ctx context.Context, run model.Run, units []string) (map[string]model.UnitHistory, error) {
	parameters := sqlc.ListUnitHistoriesParams{
		ProjectID: run.ProjectID, Recipe: run.Recipe.Name, RunID: run.ID, Units: units, Attempts: unitHistoryAttempts,
	}
	if run.Line != "" {
		parameters.Line = &run.Line
	}
	rows, err := r.read(ctx).ListUnitHistories(ctx, parameters)
	if err != nil {
		return nil, fmt.Errorf("list the units' histories: %w", mapError(err))
	}
	histories := make(map[string]model.UnitHistory, len(rows))
	for _, row := range rows {
		history := model.UnitHistory{Failed: row.Failed}
		if row.MedianUs >= 0 {
			median := time.Duration(row.MedianUs) * time.Microsecond
			history.Median = &median
		}
		histories[row.Unit] = history
	}
	return histories, nil
}

// Assigned says whether a unit of run is assigned.
func (r *RunUnitRepository) Assigned(ctx context.Context, run uuid.UUID) (bool, error) {
	assigned, err := r.read(ctx).HasAssignedRunUnit(ctx, run)
	if err != nil {
		return false, fmt.Errorf("look for an assigned unit of run %s: %w", run, mapError(err))
	}
	return assigned, nil
}

// Tally is what run's unit attempts came to.
func (r *RunUnitRepository) Tally(ctx context.Context, run uuid.UUID) (model.UnitTally, error) {
	var row sqlc.TallyRunUnitsRow
	err := r.write(ctx, func(queries *sqlc.Queries) error {
		var err error
		row, err = queries.TallyRunUnits(ctx, run)
		return err
	})
	if err != nil {
		return model.UnitTally{}, fmt.Errorf("tally the units of run %s: %w", run, mapError(err))
	}
	return model.UnitTally{
		Waiting: int(row.Waiting), Green: int(row.Green), Red: int(row.Red), Errored: int(row.Errored), TimedOut: int(row.TimedOut), Reused: int(row.Reused),
		FullOfDay: row.FullOfDay,
		Skipped:   model.SkippedPackages{Untested: int(row.Untested), Excluded: int(row.Excluded)},
	}, nil
}

// HasFullRun says whether a finished run of the project's recipe, requested within within,
// executed every unit it could (B160).
func (r *RunUnitRepository) HasFullRun(ctx context.Context, project uuid.UUID, recipe string, within time.Duration) (bool, error) {
	var found bool
	err := r.write(ctx, func(queries *sqlc.Queries) error {
		var err error
		found, err = queries.HasFullUnitRun(ctx, sqlc.HasFullUnitRunParams{ProjectID: project, Recipe: recipe, WithinSeconds: within.Seconds()})
		return err
	})
	if err != nil {
		return false, fmt.Errorf("the full run of recipe %s: %w", recipe, mapError(err))
	}
	return found, nil
}

// CancelQueued cancels every unit of run that still waits and returns their number.
func (r *RunUnitRepository) CancelQueued(ctx context.Context, run uuid.UUID) (int, error) {
	var cancelled int64
	err := r.write(ctx, func(queries *sqlc.Queries) error {
		var err error
		cancelled, err = queries.CancelQueuedRunUnits(ctx, run)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("cancel the queued units of run %s: %w", run, mapError(err))
	}
	return int(cancelled), nil
}

// columnsOf are the columns a move writes, as attempt has them; the caller adds its key and what
// it expects to find.
func columnsOf(attempt model.RunUnit) (sqlc.MoveRunUnitParams, error) {
	columns := sqlc.MoveRunUnitParams{State: string(attempt.State), Requeues: int64(attempt.Requeues), AssignmentID: attempt.Assignment}
	decision := attempt.Decision
	if decision == nil {
		return columns, nil
	}
	columns.Outcome, columns.Source = new(string(decision.Outcome)), new(string(decision.Source))
	columns.Summary = decision.Summary
	if decision.Notice != "" {
		columns.Notice = new(string(decision.Notice))
	}
	if replayed := decision.Replayed; replayed != nil {
		columns.ReplayedRun, columns.ReplayedUnit, columns.ReplayedAttempt = &replayed.Run, &replayed.Unit, new(int64(replayed.Attempt))
	}
	if !decision.FullKey.IsZero() {
		columns.FullKey = decision.FullKey[:]
	}
	if decision.Duration != nil {
		columns.DurationMs = new(decision.Duration.Milliseconds())
	}
	if decision.Log != "" {
		columns.Log = &decision.Log
	}
	if decision.Tests != nil {
		tests := *decision.Tests
		tests.Tests = nonNil(tests.Tests)
		encoded, err := json.Marshal(tests)
		if err != nil {
			return columns, fmt.Errorf("encode the tests: %w", err)
		}
		columns.Tests = encoded
	}
	return columns, nil
}

func toRunUnits(rows []sqlc.RunUnit) ([]model.RunUnit, error) {
	attempts := make([]model.RunUnit, 0, len(rows))
	for _, row := range rows {
		attempt, err := toRunUnit(row)
		if err != nil {
			return nil, err
		}
		attempts = append(attempts, attempt)
	}
	return attempts, nil
}

func toRunUnit(row sqlc.RunUnit) (model.RunUnit, error) {
	attempt := model.RunUnit{
		Run: row.RunID, Unit: row.Unit, Attempt: int(row.Attempt), Directory: row.Directory, Project: row.ProjectID,
		Recipe: row.Recipe, Rank: int(row.Rank), State: model.RunUnitState(row.State), Requeues: int(row.Requeues),
		QueuedAt: row.QueuedAt, Assignment: row.AssignmentID, DecidedAt: row.DecidedAt,
	}
	if row.BinaryIndex != nil {
		attempt.Binary = &model.UnitBinary{Index: int(*row.BinaryIndex)}
		copy(attempt.Binary.SHA256[:], row.BinarySha256)
	}
	if row.Outcome == nil || row.Source == nil {
		return attempt, nil
	}
	decision := &model.UnitDecision{Outcome: model.Verdict(*row.Outcome), Source: model.UnitSource(*row.Source), Summary: row.Summary}
	if row.Notice != nil {
		decision.Notice = model.UnitNotice(*row.Notice)
	}
	if row.ReplayedRun != nil && row.ReplayedUnit != nil && row.ReplayedAttempt != nil {
		decision.Replayed = &model.ReplayedUnit{Run: *row.ReplayedRun, Unit: *row.ReplayedUnit, Attempt: int(*row.ReplayedAttempt)}
	}
	copy(decision.FullKey[:], row.FullKey)
	if row.DurationMs != nil {
		decision.Duration = new(time.Duration(*row.DurationMs) * time.Millisecond)
	}
	if row.Log != nil {
		decision.Log = *row.Log
	}
	if row.Tests != nil {
		decision.Tests = &model.RunUnitTests{Tests: []units.TestResult{}}
		if err := json.Unmarshal(row.Tests, decision.Tests); err != nil {
			return attempt, fmt.Errorf("decode the tests of unit %s of run %s: %w", row.Unit, row.RunID, err)
		}
	}
	attempt.Decision = decision
	return attempt, nil
}
