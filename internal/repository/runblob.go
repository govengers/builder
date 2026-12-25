package repository

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// RunBlobRepository stores which files a run has (design B144).
type RunBlobRepository struct {
	transactions transactions
	// statementTime is removalStatementTime, which a test raises where the files are its subject
	// and not the time.
	statementTime string
}

// RunBlobRepositoryOptions are the dependencies of a RunBlobRepository; both are required.
type RunBlobRepositoryOptions struct {
	Pool    *pgxpool.Pool
	Auditor Auditor
}

// NewRunBlobRepository fails without the pool or the auditor.
func NewRunBlobRepository(options *RunBlobRepositoryOptions) (*RunBlobRepository, error) {
	if options == nil {
		return nil, errors.New("run blob repository: options are required")
	}
	created, err := newTransactions(options.Pool, options.Auditor)
	if err != nil {
		return nil, err
	}
	return &RunBlobRepository{transactions: created, statementTime: removalStatementTime}, nil
}

// Record gives the writer's run the file, replacing one of its name, and calls publish, which puts
// the bytes in place, once nothing refuses the file: model.ErrNotFound when the assignment or its
// run runs no longer, model.ErrTooLarge when the run's files would pass maximum bytes together or
// model.MaximumRunFiles in number,
// model.ErrKeyRevoked when the key ctx acts as was revoked.
func (r *RunBlobRepository) Record(ctx context.Context, blob model.RunBlob, writer model.BlobWriter, maximum int64, publish func() error) error {
	change := Change{Operation: "putRunBlob", Parameters: map[string]any{"run": blob.Run.String(), "name": blob.Name, "sha256": blob.SHA256}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		if _, err := queries.LockRunForBlobs(ctx, blob.Run); err != nil { // the run first (B143)
			return err
		}
		assignment := sqlc.ShareRunningAssignmentParams{ID: writer.Assignment, RunID: blob.Run, AgentID: writer.Agent, Fence: writer.Fence}
		if _, err := queries.ShareRunningAssignment(ctx, assignment); err != nil {
			return err
		}
		held, err := queries.GetRunBlobBytes(ctx, sqlc.GetRunBlobBytesParams{RunID: blob.Run, Name: blob.Name})
		if err != nil {
			return err
		}
		if held.Bytes+blob.Bytes > maximum {
			return fmt.Errorf("the run's files would be %d bytes, over %d: %w", held.Bytes+blob.Bytes, maximum, model.ErrTooLarge)
		}
		if held.Files >= model.MaximumRunFiles {
			return fmt.Errorf("the run holds %d files already: %w", held.Files, model.ErrTooLarge)
		}
		if err := publish(); err != nil {
			return err
		}
		return queries.PutRunBlob(ctx, sqlc.PutRunBlobParams{
			RunID: blob.Run, Name: blob.Name, Sha256: blob.SHA256, Bytes: blob.Bytes, Executable: blob.Executable, Transient: blob.Transient,
		})
	})
	if err != nil {
		return fmt.Errorf("record the file %q of run %s: %w", blob.Name, blob.Run, mapError(err))
	}
	return nil
}

// Held answers the bytes of the run's files, the one of the name left out.
func (r *RunBlobRepository) Held(ctx context.Context, run uuid.UUID, name string) (int64, error) {
	held, err := sqlc.New(r.transactions.database(ctx)).GetRunBlobBytes(ctx, sqlc.GetRunBlobBytesParams{RunID: run, Name: name})
	if err != nil {
		return 0, fmt.Errorf("sum the files of run %s: %w", run, mapError(err))
	}
	return held.Bytes, nil
}

// Size answers the size of the run's file of the hash to the reader's assignment,
// model.ErrNotFound when the run has none or the assignment or its run runs no longer.
func (r *RunBlobRepository) Size(ctx context.Context, run uuid.UUID, sha256 string, reader model.BlobWriter) (int64, error) {
	size, err := sqlc.New(r.transactions.database(ctx)).GetRunBlobSize(ctx, sqlc.GetRunBlobSizeParams{
		RunID: run, Sha256: sha256, AssignmentID: reader.Assignment, AgentID: reader.Agent, Fence: reader.Fence,
	})
	if err != nil {
		return 0, fmt.Errorf("read the file %s of run %s: %w", sha256, run, mapError(err))
	}
	return size, nil
}

// Named answers which of the hashes a run of the project names.
func (r *RunBlobRepository) Named(ctx context.Context, project uuid.UUID, hashes []string) (map[string]bool, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListNamedBlobs(ctx, sqlc.ListNamedBlobsParams{ProjectID: project, Hashes: hashes})
	if err != nil {
		return nil, fmt.Errorf("list the named files of project %s: %w", project, mapError(err))
	}
	named := make(map[string]bool, len(rows))
	for _, row := range rows {
		named[row] = true
	}
	return named, nil
}

const (
	// maximumRemovedRuns bounds one removal of files; the next one continues with the oldest left.
	maximumRemovedRuns = 10000
	// removalBatch is how many runs one transaction of a removal takes: it holds their files'
	// records, and an answer that names one of them waits until it commits.
	removalBatch = 200
	// removalBatchFiles is how many files one transaction takes at most, unless one run has more:
	// the runs' records are held for as long as their files take to delete.
	removalBatchFiles = 2000
	// removalLockWait bounds what a batch waits for a row another transaction holds, and
	// removalStatementTime what each of its statements may take.
	removalLockWait      = "200ms"
	removalStatementTime = "1s"
)

// NamedBytes is what the files between agents take on the data volume by the record, and how much
// of it runs hold that have not ended (B144).
func (r *RunBlobRepository) NamedBytes(ctx context.Context) (named, open int64, err error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetNamedBlobBytes(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("sum the named files: %w", mapError(err))
	}
	return row.Bytes, row.OpenBytes, nil
}

// RemoveExpiredPartFiles takes the files of the parts whose split run ended longer than kept ago
// by the database's clock, of a part others need longer than preparing ago (B140). With an error it
// answers what it took before.
func (r *RunBlobRepository) RemoveExpiredPartFiles(ctx context.Context, kept, preparing time.Duration) (model.BlobTrim, error) {
	ids, err := sqlc.New(r.transactions.database(ctx)).ListPartsWithExpiredFiles(ctx,
		sqlc.ListPartsWithExpiredFilesParams{KeptSeconds: kept.Seconds(), PreparingSeconds: preparing.Seconds(), Maximum: maximumRemovedRuns})
	trim := model.BlobTrim{}
	if err == nil {
		trim, err = r.remove(ctx, "removeExpiredPartFiles", ids)
	}
	if err != nil {
		return trim, fmt.Errorf("remove the files of parts of runs ended %s ago: %w", kept, mapError(err))
	}
	return trim, nil
}

// RemoveOverTotal takes the files of ended runs, oldest first, until the files the record names
// are maximum bytes or fewer, or none of an ended run frees any (B144). With an error it answers
// what it took before.
func (r *RunBlobRepository) RemoveOverTotal(ctx context.Context, maximum int64) (model.BlobTrim, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	trim := model.BlobTrim{}
	// Within the total nothing is ranked. What goes is decided by the ranking's own sum, never by
	// this one: the record may change between them.
	named, err := queries.GetNamedBlobBytes(ctx)
	if err == nil && named.Bytes > maximum {
		var ids []uuid.UUID
		ids, err = queries.ListRunsOverBlobTotal(ctx, sqlc.ListRunsOverBlobTotalParams{MaximumBytes: maximum, Maximum: maximumRemovedRuns})
		if err == nil {
			trim, err = r.remove(ctx, "removeRunBlobsOverTotal", ids)
		}
	}
	if err != nil {
		return trim, fmt.Errorf("remove files over their total: %w", mapError(err))
	}
	return trim, nil
}

// remove takes the files of these runs, in their order, a batch in a transaction of its own. A
// batch that waited too long for a row is left to the next removal; one that took too long is
// taken in halves, and a run that still does is left too.
func (r *RunBlobRepository) remove(ctx context.Context, operation string, ids []uuid.UUID) (model.BlobTrim, error) {
	var trim model.BlobTrim
	batches, err := r.batches(ctx, ids)
	if err != nil {
		return trim, err
	}
	for len(batches) > 0 {
		batch := batches[0]
		batches = batches[1:]
		taken, err := r.removeBatch(ctx, operation, batch)
		if refused, ok := errors.AsType[*pgconn.PgError](err); ok && (refused.Code == lockNotAvailable || refused.Code == queryCanceled) {
			if refused.Code == queryCanceled && len(batch) > 1 {
				batches = append([][]uuid.UUID{batch[:len(batch)/2], batch[len(batch)/2:]}, batches...)
				continue
			}
			wideevent.FromContext(ctx).Err("repository.blob_removal_busy", err)
			continue
		}
		if err != nil {
			return trim, err
		}
		trim.Runs = append(trim.Runs, taken.Runs...)
		trim.Files += taken.Files
		trim.Freed += taken.Freed
	}
	return trim, nil
}

// batches cuts the runs, in their order, into what one transaction takes: removalBatch runs and
// removalBatchFiles files, a run with more files alone.
func (r *RunBlobRepository) batches(ctx context.Context, ids []uuid.UUID) ([][]uuid.UUID, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := sqlc.New(r.transactions.database(ctx)).CountRunBlobs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("count the files of %d runs: %w", len(ids), err)
	}
	files := make(map[uuid.UUID]int64, len(rows))
	for _, row := range rows {
		files[row.RunID] = row.Files
	}
	var batches [][]uuid.UUID
	start, held := 0, int64(0)
	for index, id := range ids {
		if index > start && (index-start == removalBatch || held+files[id] > removalBatchFiles) {
			batches = append(batches, ids[start:index])
			start, held = index, 0
		}
		held += files[id]
	}
	return append(batches, ids[start:]), nil
}

// removeBatch takes the files of the runs of one batch that no answer holds, and marks them so
// that no answer takes them from a source any more.
func (r *RunBlobRepository) removeBatch(ctx context.Context, operation string, batch []uuid.UUID) (model.BlobTrim, error) {
	var trim model.BlobTrim
	// The audit row is written after the work, so it names what the work took (INT-002).
	audited := &changedRuns{Runs: []changedRun{}}
	err := r.transactions.write(ctx, Change{Operation: operation, Parameters: audited}, func(ctx context.Context, queries *sqlc.Queries) error {
		if err := queries.SetLocalLockTimeout(ctx, removalLockWait); err != nil {
			return err
		}
		if err := queries.SetLocalStatementTimeout(ctx, r.statementTime); err != nil {
			return err
		}
		// Locked first: the removal's snapshot follows the locks, so it sees an answer that held one.
		locked, err := queries.LockRunsOfBlobs(ctx, batch)
		if err != nil {
			return err
		}
		if len(locked) == 0 {
			return errNoChange
		}
		removed, err := queries.RemoveRunBlobs(ctx, locked)
		if err != nil {
			return err
		}
		if removed.Files == 0 {
			return errNoChange
		}
		trim = model.BlobTrim{Files: removed.Files, Freed: removed.Freed}
		trim.Runs, audited.Runs = removedRuns(batch, removed)
		return nil
	})
	if err != nil {
		return model.BlobTrim{}, err
	}
	return trim, nil
}

// removedRuns are the runs of the batch that lost files, in the batch's order, and what the audit
// says of each: when it was marked, if it was.
func removedRuns(batch []uuid.UUID, removed sqlc.RemoveRunBlobsRow) ([]uuid.UUID, []changedRun) {
	runs, audited := []uuid.UUID{}, []changedRun{}
	for _, id := range batch {
		if !slices.Contains(removed.Runs, id) {
			continue
		}
		runs = append(runs, id)
		fields := []auditedField{}
		if slices.Contains(removed.Marked, id) {
			fields = append(fields, auditedField{Field: "blobsRemovedAt", Before: nil, After: removed.RemovedAt})
		}
		audited = append(audited, changedRun{ID: id, Fields: fields})
	}
	return runs, audited
}

// DropEndedTransient takes the files only a build needed from every run that ended, and says how
// many rows it took.
func (r *RunBlobRepository) DropEndedTransient(ctx context.Context) (int64, error) {
	var dropped int64
	change := Change{Operation: "dropTransientRunBlobs", Parameters: map[string]string{}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		var err error
		dropped, err = queries.DeleteEndedTransientRunBlobs(ctx)
		if err == nil && dropped == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("drop the build files of ended runs: %w", mapError(err))
	}
	return dropped, nil
}
