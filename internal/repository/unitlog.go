package repository

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// UnitJournal reads what the record says of a units run's own log; model.ErrNotFound for an
// unknown run.
func (r *RunRepository) UnitJournal(ctx context.Context, run uuid.UUID) (*model.UnitJournal, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetRunUnitJournal(ctx, run)
	if err != nil {
		return nil, fmt.Errorf("the log of run %s: %w", run, mapError(err))
	}
	journal := &model.UnitJournal{RunState: model.RunState(row.RunState), FilesPruned: row.FilesPrunedAt != nil}
	if row.Length != nil { // it has a row
		journal.Length, journal.BuildDone, journal.Owed = *row.Length, *row.BuildDone, !*row.Settled
	}
	if row.BuildID != nil {
		journal.Build = &model.BuildLogSource{ID: *row.BuildID, Fence: *row.BuildFence, State: model.AssignmentState(*row.BuildState), Stages: agentStagesFrom(row.BuildStages), LogBytes: row.BuildLogBytes}
	}
	return journal, nil
}

// AttemptStanding reads what the record says of the run's build or unit assignment id;
// model.ErrNotFound for none of the run.
func (r *RunRepository) AttemptStanding(ctx context.Context, run, id uuid.UUID) (*model.AttemptStanding, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetAttemptStanding(ctx, sqlc.GetAttemptStandingParams{RunID: run, AssignmentID: id})
	if err != nil {
		return nil, fmt.Errorf("the assignment %s of run %s: %w", id, run, mapError(err))
	}
	standing := &model.AttemptStanding{
		RunState: model.RunState(row.RunState), FilesPruned: row.FilesPrunedAt != nil, Fence: row.Fence,
		State: model.AssignmentState(row.AssignmentState), Outcome: model.Outcome{TimedOut: row.TimedOut},
	}
	if row.RunVerdict != nil {
		standing.RunVerdict = model.Verdict(*row.RunVerdict)
	}
	if row.Verdict != nil {
		standing.Outcome.Verdict = model.Verdict(*row.Verdict)
	}
	if row.ExitCode != nil {
		standing.Outcome.ExitCode = new(int(*row.ExitCode))
	}
	if row.UnitState != nil {
		standing.Unit = model.RunUnitState(*row.UnitState)
	}
	if row.UnitSource != nil {
		standing.Source = model.UnitSource(*row.UnitSource)
	}
	if row.UnitOutcome != nil {
		standing.UnitVerdict = model.Verdict(*row.UnitOutcome)
	}
	return standing, nil
}
