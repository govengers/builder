package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// UnitResultRepository is the result store of units (design B122): their stored results per
// project, full key and trust, and the input sets their keys were computed from, per project and
// static key (B121). Builder writes it on its own, so its writes are not audited.
type UnitResultRepository struct {
	pool *pgxpool.Pool
}

// UnitResultRepositoryOptions are the dependencies of a UnitResultRepository.
type UnitResultRepositoryOptions struct {
	Pool *pgxpool.Pool // required
}

// NewUnitResultRepository fails without the pool.
func NewUnitResultRepository(options *UnitResultRepositoryOptions) (*UnitResultRepository, error) {
	if options == nil || options.Pool == nil {
		return nil, errors.New("unit result repository: Pool is required")
	}
	return &UnitResultRepository{pool: options.Pool}, nil
}

// Store writes an execution's result together with its input set, in one transaction, and
// answers whether it stored them: an incomplete execution stores nothing (B122), so a stored set is
// never replaced by a partial one. The newest write of a project's full key and trust stands. A
// result that is neither green nor red, or whose set is another project's or another execution's,
// is model.ErrInvalid.
func (r *UnitResultRepository) Store(ctx context.Context, execution model.UnitExecution) (bool, error) {
	if !execution.Complete {
		return false, nil
	}
	result, set := execution.Result, execution.Set
	if err := checkExecution(result, set); err != nil {
		return false, fmt.Errorf("store the result of %s: %w", result.Unit, err)
	}
	tests, err := json.Marshal(nonNil(result.Tests))
	if err != nil {
		return false, fmt.Errorf("store the result of %s: %w", result.Unit, err)
	}
	err = database.InTransaction(ctx, r.pool, func(transaction pgx.Tx) error {
		queries := sqlc.New(transaction)
		setID, err := queries.InsertUnitInputSet(ctx, sqlc.InsertUnitInputSetParams{
			ProjectID: set.Project, StaticKey: set.StaticKey[:], Paths: nonNil(set.Paths), Environment: nonNil(set.Environment),
			RunID: set.Run, Unit: set.Unit, Attempt: int64(set.Attempt),
		})
		if err != nil {
			return err
		}
		return queries.UpsertUnitResult(ctx, sqlc.UpsertUnitResultParams{
			ProjectID: result.Project, FullKey: result.FullKey[:], Trust: string(result.Trust), Outcome: string(result.Outcome),
			RunID: result.Run, Unit: result.Unit, Attempt: int64(result.Attempt), AssignmentID: result.Assignment,
			DurationMilliseconds: result.Duration.Milliseconds(), Tests: tests, InputSetID: setID,
		})
	})
	if err != nil {
		return false, fmt.Errorf("store the result of %s: %w", result.Unit, mapError(err))
	}
	return true, nil
}

// checkExecution refuses what the store never holds: an outcome other than green or red (errored
// says nothing about the inputs), a trust other than the two, and a set that is not the result's
// own execution's.
func checkExecution(result model.UnitResult, set model.InputSet) error {
	switch {
	case result.Outcome != model.VerdictGreen && result.Outcome != model.VerdictRed:
		return fmt.Errorf("the outcome %q: %w", result.Outcome, model.ErrInvalid)
	case !result.Trust.Valid():
		return fmt.Errorf("the trust %q: %w", result.Trust, model.ErrInvalid)
	case set.Project != result.Project || set.Run != result.Run || set.Unit != result.Unit || set.Attempt != result.Attempt:
		return fmt.Errorf("an input set of another execution: %w", model.ErrInvalid)
	}
	return nil
}

// NewestInputSet answers the newest input set of a project's static key, or model.ErrNotFound:
// a static key without one has no full key (B121).
func (r *UnitResultRepository) NewestInputSet(ctx context.Context, project uuid.UUID, staticKey model.UnitKey) (*model.InputSet, error) {
	row, err := sqlc.New(r.pool).NewestUnitInputSet(ctx, sqlc.NewestUnitInputSetParams{ProjectID: project, StaticKey: staticKey[:]})
	if err != nil {
		return nil, fmt.Errorf("find the newest input set of %s: %w", staticKey, mapError(err))
	}
	return toInputSet(row)
}

// InputSetOf answers the input set an execution stored with its result, or model.ErrNotFound when
// it stored none (B126: an attached unit's full key is computed again from its source's set).
func (r *UnitResultRepository) InputSetOf(ctx context.Context, project, run uuid.UUID, unit string, attempt int) (*model.InputSet, error) {
	row, err := sqlc.New(r.pool).UnitInputSetOf(ctx, sqlc.UnitInputSetOfParams{ProjectID: project, RunID: run, Unit: unit, Attempt: int64(attempt)})
	if err != nil {
		return nil, fmt.Errorf("find the input set of %s at run %s: %w", unit, run, mapError(err))
	}
	return toInputSet(row)
}

// Replay answers the stored result a unit of a run of that trust replays (B122): its project's
// full key judged within maximumAge by the database's clock, a clean run reading only the clean
// row and a snapshot run the newer of both; model.ErrNotFound when there is none. Whether the run
// replays at all (fresh, uncached, retryFailed) is its caller's.
func (r *UnitResultRepository) Replay(ctx context.Context, project uuid.UUID, fullKey model.UnitKey, trust model.Trust, maximumAge time.Duration) (*model.UnitResult, error) {
	trusts := make([]string, 0, 2)
	for _, replayed := range trust.Replays() {
		trusts = append(trusts, string(replayed))
	}
	row, err := sqlc.New(r.pool).ReplayUnitResult(ctx, sqlc.ReplayUnitResultParams{
		ProjectID: project, FullKey: fullKey[:], Trusts: trusts, MaximumAgeSeconds: maximumAge.Seconds(),
	})
	if err != nil {
		return nil, fmt.Errorf("find the result of %s: %w", fullKey, mapError(err))
	}
	return toUnitResult(row)
}

func toInputSet(row sqlc.UnitInputSet) (*model.InputSet, error) {
	staticKey, err := unitKey(row.StaticKey)
	if err != nil {
		return nil, err
	}
	return &model.InputSet{
		ID: row.ID, Project: row.ProjectID, StaticKey: staticKey, Paths: row.Paths, Environment: row.Environment,
		Run: row.RunID, Unit: row.Unit, Attempt: int(row.Attempt), StoredAt: row.StoredAt,
	}, nil
}

func toUnitResult(row sqlc.UnitResult) (*model.UnitResult, error) {
	fullKey, err := unitKey(row.FullKey)
	if err != nil {
		return nil, err
	}
	var tests []model.UnitTest
	if err := json.Unmarshal(row.Tests, &tests); err != nil {
		return nil, fmt.Errorf("read the tests of %s: %w", row.Unit, err)
	}
	return &model.UnitResult{
		Project: row.ProjectID, FullKey: fullKey, Trust: model.Trust(row.Trust), Outcome: model.Verdict(row.Outcome),
		Run: row.RunID, Unit: row.Unit, Attempt: int(row.Attempt), Assignment: row.AssignmentID,
		Duration: time.Duration(row.DurationMilliseconds) * time.Millisecond, Tests: tests, InputSet: row.InputSetID, JudgedAt: row.JudgedAt,
	}, nil
}

// unitKey reads a stored key; the database holds 32 bytes by its check.
func unitKey(stored []byte) (model.UnitKey, error) {
	var key model.UnitKey
	if len(stored) != len(key) {
		return key, fmt.Errorf("a stored unit key of %d bytes", len(stored))
	}
	copy(key[:], stored)
	return key, nil
}

// nonNil is an empty slice for nil: the columns are NOT NULL.
func nonNil[T any](values []T) []T {
	if values == nil {
		return []T{}
	}
	return values
}
