package repository

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/jobs"
	jobspostgres "github.com/govengers/jobs/postgresadapter"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// HousekeepingRepository is what housekeeping reads and writes in the record (B75): it marks the
// runs whose files go, reads what the record knows of the runs and projects it finds on disk, and
// enqueues a pass.
type HousekeepingRepository struct {
	transactions transactions
	jobs         *jobspostgres.Store
}

// HousekeepingRepositoryOptions are the dependencies of a HousekeepingRepository; all are
// required.
type HousekeepingRepositoryOptions struct {
	Pool     *pgxpool.Pool
	Auditor  Auditor
	JobStore *jobspostgres.Store
}

// NewHousekeepingRepository fails without a dependency.
func NewHousekeepingRepository(options *HousekeepingRepositoryOptions) (*HousekeepingRepository, error) {
	if options == nil || options.JobStore == nil {
		return nil, errors.New("housekeeping repository: the JobStore is required")
	}
	created, err := newTransactions(options.Pool, options.Auditor)
	if err != nil {
		return nil, err
	}
	return &HousekeepingRepository{transactions: created, jobs: options.JobStore}, nil
}

// MarkPruned marks at most maximum of the oldest runs that ended longer ago than retention, by
// the database's clock, as runs whose files are taken, and answers them; nothing is removed yet.
// The rows of run_files are locked first and marked by a second statement of the same
// transaction, whose snapshot is taken after the locks are held: a writer that holds one of those
// rows (an answer that names it as its source, B74) is either skipped or seen. A second pass
// skips the rows this one holds (SKIP LOCKED). run_files is no live table, so the dispatcher never
// reads what a pass marks (B75). announce gets the marked runs before the commit; the caller
// withdraws the announcement when MarkPruned fails.
func (r *HousekeepingRepository) MarkPruned(ctx context.Context, retention time.Duration, maximum int, announce func(runs []uuid.UUID)) ([]model.PrunedRun, error) {
	var marked []model.PrunedRun
	// The audit row is written after the work, so it names every field the work changed
	// (INT-002).
	audited := &changedRuns{Runs: []changedRun{}}
	err := r.transactions.write(ctx, Change{Operation: "pruneRunFiles", Parameters: audited}, func(ctx context.Context, queries *sqlc.Queries) error {
		locked, err := queries.LockPrunableRuns(ctx, sqlc.LockPrunableRunsParams{
			RetentionSeconds: retention.Seconds(), Maximum: int32(maximum), //nolint:gosec // G115: a batch is small
		})
		if err != nil {
			return err
		}
		if len(locked) == 0 {
			return errNoChange
		}
		rows, err := queries.MarkRunFilesPruned(ctx, sqlc.MarkRunFilesPrunedParams{Ids: locked, RetentionSeconds: retention.Seconds()})
		if err != nil {
			return err
		}
		ids := make([]uuid.UUID, 0, len(rows))
		for _, row := range rows {
			marked = append(marked, model.PrunedRun{ID: row.RunID, PrunedAt: *row.PrunedAt})
			audited.Runs = append(audited.Runs, changedRun{ID: row.RunID, Fields: []auditedField{{Field: "filesPrunedAt", Before: nil, After: row.PrunedAt}}})
			ids = append(ids, row.RunID)
		}
		// The files go with the run's: their bytes when no run names them any more (B144).
		if err := queries.DeleteRunBlobs(ctx, ids); err != nil {
			return err
		}
		// Before the commit: from it on, nothing in memory may still serve these logs (B75).
		announce(ids)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("mark the files of runs older than %s as pruned: %w", retention, mapError(err))
	}
	return marked, nil
}

// changedRuns are the parameters of the audit row of a MarkPruned: every run with its changed
// field, before and after.
type changedRuns struct {
	Runs []changedRun `json:"runs"`
}

type changedRun struct {
	ID     uuid.UUID      `json:"id"`
	Fields []auditedField `json:"fields"`
}

// RunFiles answers what the record knows of the runs of these ids; an id without a run is
// missing from the answer.
func (r *HousekeepingRepository) RunFiles(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]model.RunFiles, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListRunFiles(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("read %d runs: %w", len(ids), mapError(err))
	}
	found := make(map[uuid.UUID]model.RunFiles, len(rows))
	for _, row := range rows {
		found[row.ID] = model.RunFiles{ID: row.ID, ProjectID: row.ProjectID, State: model.RunState(row.State), FilesPrunedAt: row.FilesPrunedAt}
	}
	return found, nil
}

// ExistingProjects answers which of these project ids the record holds.
func (r *HousekeepingRepository) ExistingProjects(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]bool, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListProjectIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("read %d projects: %w", len(ids), mapError(err))
	}
	existing := make(map[uuid.UUID]bool, len(rows))
	for _, id := range rows {
		existing[id] = true
	}
	return existing, nil
}

// OldestRetainedAge answers how long ago, by the database's clock, the oldest run ended whose
// files are still kept; found is false without one.
func (r *HousekeepingRepository) OldestRetainedAge(ctx context.Context) (time.Duration, bool, error) {
	seconds, err := sqlc.New(r.transactions.database(ctx)).GetOldestRetainedRunAge(ctx)
	if err != nil {
		if errors.Is(mapError(err), model.ErrNotFound) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("read the oldest retained run: %w", mapError(err))
	}
	return time.Duration(seconds * float64(time.Second)), true, nil
}

// RequestPass enqueues a housekeeping pass in the transaction of ctx, the engine's or one of its
// own with its audit row (JOB-007); a pass that waits to start already takes the request
// (UniqueKey). It answers the job's id.
func (r *HousekeepingRepository) RequestPass(ctx context.Context) (uuid.UUID, error) {
	var id uuid.UUID
	err := r.transactions.write(ctx, Change{Operation: "runHousekeeping"}, func(ctx context.Context, _ *sqlc.Queries) error {
		job := model.HousekeepingPassKind.New(model.HousekeepingPass{}, &jobs.EnqueueOptions{UniqueKey: model.HousekeepingPassKey})
		ids, err := r.jobs.Enqueue(ctx, r.transactions.database(ctx), job)
		if err != nil {
			return err
		}
		id = ids[0]
		return nil
	})
	if err != nil {
		return uuid.Nil, fmt.Errorf("request a housekeeping pass: %w", err)
	}
	return id, nil
}

// MissingRunFiles says whether a run ended without its row in run_files: one that ended before
// the table and its triggers existed (B75).
func (r *HousekeepingRepository) MissingRunFiles(ctx context.Context) (bool, error) {
	missing, err := sqlc.New(r.transactions.database(ctx)).AnyRunFilesMissing(ctx)
	if err != nil {
		return false, fmt.Errorf("look for runs without their end: %w", mapError(err))
	}
	return missing, nil
}

// BackfillRunFiles records the ends of at most maximum ended runs without their row after the run
// id after, in id order, and answers the last id it read, uuid.Nil once none is left, and how many
// it recorded. Each call is a statement of its own: the backfill is bounded, and a pass that
// starts again reads only what is still missing.
func (r *HousekeepingRepository) BackfillRunFiles(ctx context.Context, after uuid.UUID, maximum int) (uuid.UUID, int, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).BackfillRunFiles(ctx, sqlc.BackfillRunFilesParams{
		AfterID: after, Maximum: int32(maximum), //nolint:gosec // G115: a batch is small
	})
	if err != nil {
		return uuid.Nil, 0, fmt.Errorf("record the ends of runs after %s: %w", after, mapError(err))
	}
	if row.Scanned < int64(maximum) {
		return uuid.Nil, int(row.Inserted), nil
	}
	return row.LastID, int(row.Inserted), nil
}

// RequestConsolidation enqueues the consolidation of the project's repository; one that waits
// to start already takes the request (B75).
func (r *HousekeepingRepository) RequestConsolidation(ctx context.Context, project uuid.UUID) error {
	err := r.transactions.write(ctx, Change{Operation: "consolidateRepository", Parameters: map[string]string{"project": project.String()}},
		func(ctx context.Context, _ *sqlc.Queries) error {
			job := model.ConsolidationKind.New(model.ConsolidationPayload{ProjectID: project}, &jobs.EnqueueOptions{UniqueKey: model.ConsolidationKey(project)})
			_, err := r.jobs.Enqueue(ctx, r.transactions.database(ctx), job)
			return err
		})
	if err != nil {
		return fmt.Errorf("request the consolidation of project %s: %w", project, err)
	}
	return nil
}

// RequestCollection enqueues a collection's window of its own for the project's repository (B117);
// one that waits to start already takes the request.
func (r *HousekeepingRepository) RequestCollection(ctx context.Context, project uuid.UUID, eventual bool) error {
	err := r.transactions.write(ctx, Change{Operation: "collectRepository", Parameters: map[string]string{"project": project.String()}},
		func(ctx context.Context, _ *sqlc.Queries) error {
			job := model.CollectionKind.New(model.CollectionPayload{ProjectID: project, Eventual: eventual}, &jobs.EnqueueOptions{UniqueKey: model.CollectionKey(project)})
			_, err := r.jobs.Enqueue(ctx, r.transactions.database(ctx), job)
			return err
		})
	if err != nil {
		return fmt.Errorf("request the collection of project %s: %w", project, err)
	}
	return nil
}

// SettledMarks answers which of these runs are marked as pruned, read under a row lock that waits
// for a transaction still writing a mark (FOR SHARE), at most lockTimeout: a mark whose commit's
// answer was lost is read only once its outcome is established (B75). A wait that runs out is an
// error, and the caller leaves the outcome open.
func (r *HousekeepingRepository) SettledMarks(ctx context.Context, runs []uuid.UUID, lockTimeout time.Duration) (map[uuid.UUID]bool, error) {
	marked := map[uuid.UUID]bool{}
	err := database.InTransaction(ctx, r.transactions.pool, func(transaction pgx.Tx) error {
		queries := sqlc.New(transaction)
		if err := queries.SetLocalLockTimeout(ctx, strconv.FormatInt(lockTimeout.Milliseconds(), 10)+"ms"); err != nil {
			return err
		}
		rows, err := queries.LockRunFilesToSettle(ctx, runs)
		if err != nil {
			return err
		}
		for _, row := range rows {
			marked[row.RunID] = row.PrunedAt != nil
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read the marks of %d runs: %w", len(runs), mapError(err))
	}
	return marked, nil
}
