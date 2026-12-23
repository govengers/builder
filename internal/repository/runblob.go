package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// RunBlobRepository stores which files a run has (design B144).
type RunBlobRepository struct {
	transactions transactions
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
	return &RunBlobRepository{transactions: created}, nil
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
