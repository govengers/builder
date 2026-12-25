package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// Page is a page of at most maximum of run's unit attempts after the first skipped, those that
// failed first, then those that run or wait.
func (r *RunUnitRepository) Page(ctx context.Context, run uuid.UUID, skipped, maximum int) ([]model.RunUnitView, error) {
	rows, err := r.read(ctx).PageRunUnits(ctx, sqlc.PageRunUnitsParams{RunID: run, Skipped: int32(skipped), Maximum: int32(maximum)}) //nolint:gosec // a page's bounds
	if err != nil {
		return nil, fmt.Errorf("page the units of run %s: %w", run, mapError(err))
	}
	views := make([]model.RunUnitView, len(rows))
	for index, row := range rows {
		view := viewOf(viewColumns{
			run: run, unit: row.Unit, attempt: row.Attempt, assignment: row.AssignmentID, outcome: row.Outcome, source: row.Source,
			notice: row.Notice, durationMs: row.DurationMs, log: row.Log, agent: row.AgentName,
		})
		view.Directory, view.State, view.DecidedAt = row.Directory, model.RunUnitState(row.State), row.DecidedAt
		view.AgentID, view.AssignedAt = row.AgentID, row.AssignedAt
		if view.Decision != nil {
			view.Decision.Summary = row.Summary
		}
		if row.HasTests {
			view.Tests = &model.RunUnitTestSummary{
				Passed: int(row.Passed), Failed: int(row.Failed), Skipped: int(row.Skipped),
				Omitted: int(max(0, row.Passed+row.Failed+row.Skipped-row.Kept)), FailedNames: row.FailedTests,
			}
		}
		views[index] = view
	}
	return views, nil
}

// viewColumns are what both reads of a unit's view have of it.
type viewColumns struct {
	run                     uuid.UUID
	unit                    string
	attempt                 int64
	assignment              *uuid.UUID
	outcome, source, notice *string
	durationMs              *int64
	log, agent              *string
}

// viewOf is the view of one attempt's columns; one without an outcome has no decision.
func viewOf(columns viewColumns) model.RunUnitView {
	view := model.RunUnitView{RunUnit: model.RunUnit{Run: columns.run, Unit: columns.unit, Attempt: int(columns.attempt), Assignment: columns.assignment}}
	if columns.agent != nil {
		view.AgentName = *columns.agent
	}
	if columns.outcome == nil || columns.source == nil {
		return view
	}
	decision := &model.UnitDecision{Outcome: model.Verdict(*columns.outcome), Source: model.UnitSource(*columns.source)}
	if columns.notice != nil {
		decision.Notice = model.UnitNotice(*columns.notice)
	}
	if columns.durationMs != nil {
		decision.Duration = new(time.Duration(*columns.durationMs) * time.Millisecond)
	}
	if columns.log != nil {
		decision.Log = *columns.log
	}
	view.Decision = decision
	return view
}

// Counts counts run's unit attempts.
func (r *RunUnitRepository) Counts(ctx context.Context, run uuid.UUID) (model.RunUnitCounts, error) {
	var counts model.RunUnitCounts
	rows, err := r.read(ctx).CountRunUnitsByState(ctx, run)
	if err != nil {
		return counts, fmt.Errorf("count the units of run %s: %w", run, mapError(err))
	}
	for _, row := range rows {
		var outcome, notice string
		if row.Outcome != nil {
			outcome = *row.Outcome
		}
		if row.Notice != nil {
			notice = *row.Notice
		}
		counts.Add(model.RunUnitState(row.State), model.Verdict(outcome), model.UnitNotice(notice), int(row.Units))
	}
	return counts, nil
}

// Find is the attempt of run's unit that name, its import path or directory, names: the newest
// one for attempt 0. model.ErrNotFound without one.
func (r *RunUnitRepository) Find(ctx context.Context, run uuid.UUID, name string, attempt int) (*model.FoundRunUnit, error) {
	wanted := sqlc.FindRunUnitParams{RunID: run, Name: name}
	if attempt > 0 {
		wanted.Attempt = new(int64(attempt))
	}
	row, err := r.read(ctx).FindRunUnit(ctx, wanted)
	if err != nil {
		return nil, fmt.Errorf("find unit %s of run %s: %w", name, run, mapError(err))
	}
	unit, err := toRunUnit(row.RunUnit)
	if err != nil {
		return nil, fmt.Errorf("find unit %s of run %s: %w", name, run, err)
	}
	found := &model.FoundRunUnit{RunUnit: unit, RunState: model.RunState(row.RunState)}
	if row.Fence != nil {
		found.Fence = *row.Fence
	}
	return found, nil
}

// The most unlogged attempts, and runs whose logs are owed, read at once.
const unloggedPage = 100

// Unlogged is the next decided attempts of run whose line its log lacks, in the order they ended
// (B128), empty once none is left.
func (r *RunUnitRepository) Unlogged(ctx context.Context, run uuid.UUID) ([]model.RunUnitView, error) {
	rows, err := r.read(ctx).ListUnloggedRunUnits(ctx, sqlc.ListUnloggedRunUnitsParams{RunID: run, Maximum: unloggedPage})
	if err != nil {
		return nil, fmt.Errorf("list the unlogged units of run %s: %w", run, mapError(err))
	}
	views := make([]model.RunUnitView, len(rows))
	for index, row := range rows {
		views[index] = lineView(run, row)
	}
	return views, nil
}

// Logged is the attempts of run whose line its log holds, in the order they ended, a page from
// the skip-th on, empty once none is left.
func (r *RunUnitRepository) Logged(ctx context.Context, run uuid.UUID, skip int) ([]model.RunUnitView, error) {
	rows, err := r.read(ctx).ListLoggedRunUnits(ctx, sqlc.ListLoggedRunUnitsParams{RunID: run, Skip: int64(skip), Maximum: unloggedPage})
	if err != nil {
		return nil, fmt.Errorf("list the logged units of run %s: %w", run, mapError(err))
	}
	views := make([]model.RunUnitView, len(rows))
	for index, row := range rows {
		views[index] = lineView(run, sqlc.ListUnloggedRunUnitsRow(row))
	}
	return views, nil
}

// lineView is what an attempt's line in its run's log says.
func lineView(run uuid.UUID, row sqlc.ListUnloggedRunUnitsRow) model.RunUnitView {
	view := viewOf(viewColumns{
		run: run, unit: row.Unit, attempt: row.Attempt, assignment: row.AssignmentID, outcome: row.Outcome, source: row.Source,
		notice: row.Notice, durationMs: row.DurationMs, log: row.Log, agent: row.AgentName,
	})
	if row.AssignmentID != nil && row.Fence != nil && row.AgentID != nil && row.AssignmentState != nil && row.Summary != nil {
		view.Execution = &model.Assignment{
			ID: *row.AssignmentID, Run: run, Agent: *row.AgentID, Fence: *row.Fence, State: model.AssignmentState(*row.AssignmentState),
			EndedAt: row.EndedAt, Outcome: model.Outcome{Summary: *row.Summary}, LogBytes: row.LogBytes,
		}
	}
	return view
}

// CommitLog counts a part appended to a run's log and marks the units whose lines are in it, all
// or nothing; model.ErrConflict when the log counts something else than the part follows.
func (r *RunUnitRepository) CommitLog(ctx context.Context, part model.UnitLogCommit) error {
	err := r.write(ctx, func(queries *sqlc.Queries) error {
		rows, err := queries.CommitRunUnitLog(ctx, sqlc.CommitRunUnitLogParams{RunID: part.Run, Counted: part.Counted, Length: part.Length, BuildDone: part.BuildDone})
		if err != nil {
			return err
		}
		if rows == 0 {
			return fmt.Errorf("its log counts no longer %d bytes: %w", part.Counted, model.ErrConflict)
		}
		for _, line := range part.Lines {
			if err := queries.MarkRunUnitLogged(ctx, sqlc.MarkRunUnitLoggedParams{RunID: part.Run, Unit: line.Unit, Attempt: int64(line.Attempt)}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("count the log of run %s: %w", part.Run, mapError(err))
	}
	return nil
}

// logLockWait bounds the wait for a write of a run's log row that is still under way.
const logLockWait = "5s"

// CountedLog is how many bytes of the run's log count, read once no write of it is under way: a
// commit whose answer was lost may still be landing.
func (r *RunUnitRepository) CountedLog(ctx context.Context, run uuid.UUID) (int64, error) {
	var length int64
	err := r.write(ctx, func(queries *sqlc.Queries) error {
		if err := queries.SetLocalLockTimeout(ctx, logLockWait); err != nil {
			return err
		}
		var err error
		length, err = queries.LockRunUnitLog(ctx, run)
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("lock the log of run %s: %w", run, mapError(err))
	}
	return length, nil
}

// LogsOwed are the units runs whose log the server still owes, all of them.
func (r *RunUnitRepository) LogsOwed(ctx context.Context) ([]uuid.UUID, error) {
	return r.LogsOwedEachPageWithin(ctx, nil)
}

// LogsOwedEachPageWithin is LogsOwed with each page within a bound of its own.
func (r *RunUnitRepository) LogsOwedEachPageWithin(ctx context.Context, bound PageBound) ([]uuid.UUID, error) {
	var owed []uuid.UUID
	after := uuid.Nil
	for {
		reading, cancel := bound.of(ctx)
		page, err := r.read(ctx).ListRunUnitLogsOwed(reading, sqlc.ListRunUnitLogsOwedParams{After: after, Maximum: unloggedPage})
		cancel()
		if err != nil {
			return nil, fmt.Errorf("list the units runs whose logs are owed: %w", mapError(err))
		}
		owed = append(owed, page...)
		if len(page) < unloggedPage {
			return owed, nil
		}
		after = page[len(page)-1]
	}
}

// SettleLog notes that nothing more comes into the units run's log, if the record says so: its
// files are gone, or it ended and every part is in. It answers whether it did.
func (r *RunUnitRepository) SettleLog(ctx context.Context, run uuid.UUID) (bool, error) {
	var rows int64
	// in a transaction: a bound that cuts it must not leave a log settled that the caller was not
	// told of, for only that caller wakes its readers
	err := r.write(ctx, func(queries *sqlc.Queries) (err error) {
		rows, err = queries.SettleRunUnitLog(ctx, run)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("settle the log of run %s: %w", run, mapError(err))
	}
	return rows > 0, nil
}
