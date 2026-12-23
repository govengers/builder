package repository

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// UnitResultRepository is the result store of units (design B122): their stored results per
// project, full key and trust, and the input sets their keys were computed from, per project and
// static key (B121). Builder writes it on its own, so its writes are not audited. Its methods join
// the caller's transaction in ctx.
type UnitResultRepository struct {
	transactions transactions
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
	return &UnitResultRepository{transactions: transactions{pool: options.Pool}}, nil
}

// maximumTestsBytes bounds a stored result's tests as the store encodes them: B123's 1 MiB of
// optional detail, summarised past it.
const maximumTestsBytes = 1 << 20

// Store writes an execution's result together with its input set, in one transaction, and
// answers whether they are stored: an incomplete execution stores nothing (B122), so a stored set
// is never replaced by a partial one. The newest write of a project's full key and trust stands;
// the same execution's write again (a retry after a commit without an answer, B81, or two at once)
// finds its set stored and leaves the row alone, so it never takes back a newer execution's row.
// Tests past maximumTestsBytes are summarised (TestsOmitted). A result that is neither green nor
// red, with a zero key or a trust other than the two, or whose set is not its own execution's, is
// model.ErrInvalid.
func (r *UnitResultRepository) Store(ctx context.Context, execution model.UnitExecution) (bool, error) {
	if !execution.Complete {
		return false, nil
	}
	result, set := execution.Result, execution.Set
	if err := checkExecution(result, set); err != nil {
		return false, fmt.Errorf("store the result of %s: %w", result.Unit, err)
	}
	tests, omitted, err := summarisedTests(result.Tests)
	if err != nil {
		return false, fmt.Errorf("store the result of %s: %w", result.Unit, err)
	}
	err = r.apart(ctx, func(queries *sqlc.Queries) error {
		stored, err := queries.InsertUnitInputSet(ctx, sqlc.InsertUnitInputSetParams{
			ProjectID: set.Project, StaticKey: set.StaticKey[:], Paths: nonNil(set.Paths), Environment: nonNil(set.Environment),
			RunID: set.Run, Unit: set.Unit, Attempt: int64(set.Attempt),
		})
		if err != nil || !stored.Inserted {
			return err // a set stored before: its row was written with it
		}
		// the row names its own execution's set, of its project: checkExecution holds it
		result.InputSet, result.TestsOmitted = stored.ID, omitted
		return upsertUnitResult(ctx, queries, result, tests)
	})
	if err != nil {
		return false, fmt.Errorf("store the result of %s: %w", result.Unit, mapError(err))
	}
	return true, nil
}

// apart runs work as one unit that fails on its own: in the caller's transaction as a savepoint,
// so a failed write leaves that transaction usable, else in a transaction of its own.
func (r *UnitResultRepository) apart(ctx context.Context, work func(queries *sqlc.Queries) error) error {
	inside := func(transaction pgx.Tx) error { return work(sqlc.New(transaction)) }
	if transaction := postgresadapter.TransactionFrom(ctx); transaction != nil {
		outer, ok := transaction.(interface {
			Begin(ctx context.Context) (pgx.Tx, error)
		})
		if !ok {
			return errors.New("the caller's transaction takes no savepoint")
		}
		return pgx.BeginFunc(ctx, outer, inside)
	}
	return database.InTransaction(ctx, r.transactions.pool, inside)
}

func (r *UnitResultRepository) queries(ctx context.Context) *sqlc.Queries {
	return sqlc.New(r.transactions.database(ctx))
}

func upsertUnitResult(ctx context.Context, queries *sqlc.Queries, result model.UnitResult, tests []byte) error {
	return queries.UpsertUnitResult(ctx, sqlc.UpsertUnitResultParams{
		ProjectID: result.Project, FullKey: result.FullKey[:], Trust: string(result.Trust), Outcome: string(result.Outcome),
		RunID: result.Run, Unit: result.Unit, Attempt: int64(result.Attempt), AssignmentID: result.Assignment,
		DurationMilliseconds: result.Duration.Milliseconds(), Tests: tests, TestsOmitted: int64(result.TestsOmitted),
		Passed: int64(result.Passed), Skipped: int64(result.Skipped), InputSetID: result.InputSet,
	})
}

// Prune removes the rows past maximumAge, which no run replays, and then the input sets no row
// names that are as old.
func (r *UnitResultRepository) Prune(ctx context.Context, maximumAge time.Duration) (int64, error) {
	results, err := r.queries(ctx).PruneUnitResults(ctx, maximumAge.Seconds())
	if err != nil {
		return 0, fmt.Errorf("prune the unit results: %w", mapError(err))
	}
	sets, err := r.queries(ctx).PruneUnitInputSets(ctx, maximumAge.Seconds())
	if err != nil {
		return results, fmt.Errorf("prune the unit input sets: %w", mapError(err))
	}
	return results + sets, nil
}

// Drop removes the rows of a full key, of either trust, and answers the runs whose green it
// removed, the newest first (B160).
func (r *UnitResultRepository) Drop(ctx context.Context, project uuid.UUID, fullKey model.UnitKey) ([]uuid.UUID, error) {
	runs, err := r.queries(ctx).DropUnitResults(ctx, sqlc.DropUnitResultsParams{ProjectID: project, FullKey: fullKey[:]})
	if err != nil {
		return nil, fmt.Errorf("drop the results of %s: %w", fullKey, mapError(err))
	}
	return runs, nil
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
	case result.FullKey.IsZero() || set.StaticKey.IsZero():
		return fmt.Errorf("a zero key: %w", model.ErrInvalid)
	case set.Project != result.Project || set.Run != result.Run || set.Unit != result.Unit || set.Attempt != result.Attempt:
		return fmt.Errorf("an input set of another execution: %w", model.ErrInvalid)
	}
	return nil
}

// summarisedTests encodes tests within maximumTestsBytes, B123's optional detail: the failed ones
// first, then the others in their order, as many as fit; it answers how many it left out.
func summarisedTests(tests []model.UnitTest) ([]byte, int, error) {
	encoded, err := json.Marshal(nonNil(tests))
	if err != nil || len(encoded) <= maximumTestsBytes {
		return encoded, 0, err
	}
	ordered := slices.Clone(tests)
	slices.SortStableFunc(ordered, func(a, b model.UnitTest) int {
		return cmp.Compare(failedFirst(a), failedFirst(b))
	})
	// the largest prefix that fits: its encoding grows with every test it holds
	kept := sort.Search(len(ordered)+1, func(count int) bool {
		prefix, _ := json.Marshal(ordered[:count])
		return len(prefix) > maximumTestsBytes
	}) - 1
	encoded, err = json.Marshal(ordered[:kept])
	return encoded, len(ordered) - kept, err
}

// failedFirst orders a failed test before the others.
func failedFirst(test model.UnitTest) int {
	if test.Outcome == "fail" {
		return 0
	}
	return 1
}

// NewestInputSet answers the newest input set of a project's static key, or model.ErrNotFound:
// a static key without one has no full key (B121).
func (r *UnitResultRepository) NewestInputSet(ctx context.Context, project uuid.UUID, staticKey model.UnitKey) (*model.InputSet, error) {
	row, err := r.queries(ctx).NewestUnitInputSet(ctx, sqlc.NewestUnitInputSetParams{ProjectID: project, StaticKey: staticKey[:]})
	if err != nil {
		return nil, fmt.Errorf("find the newest input set of %s: %w", staticKey, mapError(err))
	}
	return toInputSet(row)
}

// InputSetOf answers the input set an execution stored with its result, or model.ErrNotFound when
// it stored none (B126: an attached unit's full key is computed again from its source's set).
func (r *UnitResultRepository) InputSetOf(ctx context.Context, project, run uuid.UUID, unit string, attempt int) (*model.InputSet, error) {
	row, err := r.queries(ctx).UnitInputSetOf(ctx, sqlc.UnitInputSetOfParams{ProjectID: project, RunID: run, Unit: unit, Attempt: int64(attempt)})
	if err != nil {
		return nil, fmt.Errorf("find the input set of %s at run %s: %w", unit, run, mapError(err))
	}
	return toInputSet(row)
}

// Replay answers the stored result a unit of a run of that trust replays (B122): its project's
// full key judged within maximumAge by the database's clock, a clean run reading only the clean
// row and a snapshot run the newer of both; model.ErrNotFound when there is none. Whether the run
// replays at all (fresh, uncached, retryFailed) is its caller's. A trust other than the two or a
// zero key is model.ErrInvalid: neither may read more than a clean run's own rows.
func (r *UnitResultRepository) Replay(ctx context.Context, project uuid.UUID, fullKey model.UnitKey, trust model.Trust, maximumAge time.Duration) (*model.UnitResult, error) {
	if !trust.Valid() || fullKey.IsZero() {
		return nil, fmt.Errorf("find the result of %s for the trust %q: %w", fullKey, trust, model.ErrInvalid)
	}
	trusts := make([]string, 0, 2)
	for _, replayed := range trust.Replays() {
		trusts = append(trusts, string(replayed))
	}
	row, err := r.queries(ctx).ReplayUnitResult(ctx, sqlc.ReplayUnitResultParams{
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
		Duration: time.Duration(row.DurationMilliseconds) * time.Millisecond, Tests: tests, TestsOmitted: int(row.TestsOmitted), Passed: int(row.Passed), Skipped: int(row.Skipped),
		InputSet: row.InputSetID, JudgedAt: row.JudgedAt,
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
