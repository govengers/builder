package repository

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// What the planning of units runs reads and writes of the runs (B120, B124, B143).

// InOneTransaction runs work in one transaction, which its context carries, audited as operation.
func (r *RunRepository) InOneTransaction(ctx context.Context, operation string, work func(ctx context.Context) error) error {
	return r.transactions.write(ctx, Change{Operation: operation}, func(ctx context.Context, _ *sqlc.Queries) error { return work(ctx) })
}

// Lock locks the run's row until the transaction ctx carries ends.
func (r *RunRepository) Lock(ctx context.Context, id uuid.UUID) error {
	if _, err := sqlc.New(r.transactions.database(ctx)).LockRun(ctx, id); err != nil {
		return fmt.Errorf("lock run %s: %w", id, mapError(err))
	}
	return nil
}

// LockAndRead locks the runs' rows until the transaction ctx carries ends, then reads them.
func (r *RunRepository) LockAndRead(ctx context.Context, ids []uuid.UUID) ([]model.Run, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	if _, err := queries.LockRuns(ctx, ids); err != nil {
		return nil, fmt.Errorf("lock %d runs: %w", len(ids), mapError(err))
	}
	rows, err := queries.ListRunsByIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("read %d runs: %w", len(ids), mapError(err))
	}
	found := make([]*model.Run, 0, len(rows))
	for _, row := range rows {
		found = append(found, toRun(row.Run, row.Project, row.FilesPrunedAt))
	}
	if err := withAssignments(ctx, queries, found); err != nil {
		return nil, fmt.Errorf("read %d runs: %w", len(ids), err)
	}
	runs := make([]model.Run, 0, len(found))
	for _, run := range found {
		runs = append(runs, *run)
	}
	return runs, nil
}

// SetPlan records the hash of a units run's plan (B120) and the run's trust (B114).
func (r *RunRepository) SetPlan(ctx context.Context, id uuid.UUID, sum []byte, trust model.Trust) error {
	if err := sqlc.New(r.transactions.database(ctx)).SetRunPlan(ctx, sqlc.SetRunPlanParams{ID: id, PlanSha256: sum, Trust: new(string(trust))}); err != nil {
		return fmt.Errorf("record the plan of run %s: %w", id, mapError(err))
	}
	return nil
}

// Trust is the trust SetPlan recorded, "" for a run without a readable one: such a run replays
// nothing.
func (r *RunRepository) Trust(ctx context.Context, id uuid.UUID) (model.Trust, error) {
	stored, err := sqlc.New(r.transactions.database(ctx)).GetRunTrust(ctx, id)
	if err != nil {
		return "", fmt.Errorf("the trust of run %s: %w", id, mapError(err))
	}
	if trust := model.Trust(stored); trust.Valid() {
		return trust, nil
	}
	return "", nil
}

// SetFullOfDay records that the run executes every unit as its recipe's full run of the day (B160).
func (r *RunRepository) SetFullOfDay(ctx context.Context, id uuid.UUID) error {
	if err := sqlc.New(r.transactions.database(ctx)).SetRunFullOfDay(ctx, id); err != nil {
		return fmt.Errorf("record the full run of the day %s: %w", id, mapError(err))
	}
	return nil
}

// SetSkippedPackages records how many packages the run's build left no unit of (B120).
func (r *RunRepository) SetSkippedPackages(ctx context.Context, id uuid.UUID, skipped model.SkippedPackages) error {
	parameters := sqlc.SetRunSkippedPackagesParams{ID: id, Untested: new(int64(skipped.Untested)), Excluded: new(int64(skipped.Excluded))}
	if err := sqlc.New(r.transactions.database(ctx)).SetRunSkippedPackages(ctx, parameters); err != nil {
		return fmt.Errorf("record the skipped packages of run %s: %w", id, mapError(err))
	}
	return nil
}

// Plan is the hash SetPlan recorded, nil for none.
func (r *RunRepository) Plan(ctx context.Context, id uuid.UUID) ([]byte, error) {
	sum, err := sqlc.New(r.transactions.database(ctx)).GetRunPlan(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("the plan of run %s: %w", id, mapError(err))
	}
	return sum, nil
}

// SetFirstFailure records the run's first red unit unless it has one (B124).
func (r *RunRepository) SetFirstFailure(ctx context.Context, id uuid.UUID, failure model.FirstFailure) error {
	encoded, err := json.Marshal(failure)
	if err != nil {
		return err
	}
	if err := sqlc.New(r.transactions.database(ctx)).SetRunFirstFailure(ctx, sqlc.SetRunFirstFailureParams{ID: id, FirstFailure: encoded}); err != nil {
		return fmt.Errorf("record the first failure of run %s: %w", id, mapError(err))
	}
	return nil
}

// FirstFailure is the run's first red unit, false while it has none.
func (r *RunRepository) FirstFailure(ctx context.Context, id uuid.UUID) (model.FirstFailure, bool, error) {
	var failure model.FirstFailure
	encoded, err := sqlc.New(r.transactions.database(ctx)).GetRunFirstFailure(ctx, id)
	if err != nil {
		return failure, false, fmt.Errorf("the first failure of run %s: %w", id, mapError(err))
	}
	if encoded == nil {
		return failure, false, nil
	}
	if err := json.Unmarshal(encoded, &failure); err != nil {
		return failure, false, fmt.Errorf("the first failure of run %s: %w", id, err)
	}
	return failure, true, nil
}

// firstFailureOf is the stored first failure, nil for none. Only SetFirstFailure writes the
// column, so what does not decode is no failure to show.
func firstFailureOf(encoded []byte) *model.FirstFailure {
	var failure model.FirstFailure
	if encoded == nil || json.Unmarshal(encoded, &failure) != nil {
		return nil
	}
	return &failure
}
