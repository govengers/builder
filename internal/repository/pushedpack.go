package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// The chunks of pushed packs are no changes of the record: written with no audit row, beside the
// push's receive.

// WritePushedPack writes the chunks body hands it, of one receive, in one transaction that does
// not wait for the disk (B167): the header's commit covers it. Its commit ends with ctx, unlike
// other commits: it decides nothing, and a push given up must not wait for it.
func (r *RunRepository) WritePushedPack(ctx context.Context, receive uuid.UUID, body func(chunk func([]byte) error) error) error {
	err := r.writeChunks(ctx, receive, body)
	if err != nil {
		return fmt.Errorf("write the chunks of receive %s: %w", receive, mapError(err))
	}
	return nil
}

func (r *RunRepository) writeChunks(ctx context.Context, receive uuid.UUID, body func(chunk func([]byte) error) error) error {
	transaction, err := r.transactions.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = transaction.Rollback(ctx) }() // a no-op after the commit
	queries := sqlc.New(transaction)
	if err := queries.CommitWithoutWaiting(ctx); err != nil {
		return err
	}
	number := int64(0)
	if err := body(func(chunk []byte) error {
		err := queries.InsertPushedPackChunk(ctx, sqlc.InsertPushedPackChunkParams{ReceiveID: receive, Number: number, Body: chunk})
		number++
		return err
	}); err != nil {
		return err
	}
	return transaction.Commit(ctx)
}

// KeepPushedPack writes the header of a push kept for a later count (B92) in a transaction of its
// own: its client is told that it landed.
func (r *RunRepository) KeepPushedPack(ctx context.Context, project, run uuid.UUID, pack model.PushedPack) error {
	change := Change{Operation: "keepPushedPack", Parameters: map[string]string{"id": run.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		// Locked and looked at here: a cancel that won must not be followed by a header.
		state, err := queries.LockQueuedRun(ctx, run)
		if err != nil {
			return err
		}
		if state != string(model.RunStateWaiting) {
			return fmt.Errorf("the run is %s, not waiting: %w", state, model.ErrConflict)
		}
		return insertPushedPack(ctx, queries, project, run, pack)
	})
	if err != nil {
		return fmt.Errorf("keep the pushed pack of run %s: %w", run, mapError(err))
	}
	return nil
}

// errPackIncomplete is a header whose chunks are not all in the record.
var errPackIncomplete = errors.New("the chunks of the pushed pack are not all there")

// insertPushedPack writes the header of the run's push, over chunks written before. A
// run that has a header already keeps it; one of another commit is model.ErrConflict.
func insertPushedPack(ctx context.Context, queries *sqlc.Queries, project, run uuid.UUID, pack model.PushedPack) error {
	written, err := queries.InsertPushedPack(ctx, sqlc.InsertPushedPackParams{
		RunID: run, ProjectID: project, ReceiveID: pack.ReceiveID, Tip: pack.Tip, Tree: pack.Tree, Parent: pack.Parent, Chunks: int64(pack.Chunks), Bytes: pack.Bytes, Sha256: pack.SHA256[:],
	})
	if err != nil || written == 1 {
		return err
	}
	kept, err := queries.PushedPack(ctx, run)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return errPackIncomplete
	case err != nil:
		return err
	case kept.Tip != pack.Tip:
		return fmt.Errorf("the run's push is kept with commit %s, not %s: %w", kept.Tip, pack.Tip, model.ErrConflict)
	}
	return nil
}

// PushedPack is the header of the run's push; model.ErrNotFound when the record holds none.
func (r *RunRepository) PushedPack(ctx context.Context, run uuid.UUID) (model.PushedPack, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).PushedPack(ctx, run)
	if err != nil {
		return model.PushedPack{}, fmt.Errorf("read the pushed pack of run %s: %w", run, mapError(err))
	}
	pack := model.PushedPack{ReceiveID: row.ReceiveID, Tip: row.Tip, Tree: row.Tree, Parent: row.Parent, Chunks: int(row.Chunks), Bytes: row.Bytes}
	copy(pack.SHA256[:], row.Sha256)
	return pack, nil
}

// keptPushesPage is one statement's share of the kept pushes.
const keptPushesPage = 500

// KeptPush names one push the record holds.
type KeptPush struct {
	Run, Project uuid.UUID
	// Holds is the commit and tree its header names.
	Holds model.Snapshot
}

// KeptPushes are the pushes the record holds, oldest first (B167), each page of the read within a
// bound of its own.
func (r *RunRepository) KeptPushes(ctx context.Context, page PageBound) ([]KeptPush, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	var kept []KeptPush
	after := sqlc.ListPushedPacksParams{Maximum: keptPushesPage}
	for {
		reading, cancel := page.of(ctx)
		rows, err := queries.ListPushedPacks(reading, after)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("list the pushed packs: %w", mapError(err))
		}
		for _, row := range rows {
			kept = append(kept, KeptPush{Run: row.RunID, Project: row.ProjectID, Holds: model.Snapshot{Commit: row.Tip, Tree: row.Tree}})
			after.AfterCreatedAt, after.AfterRun = row.CreatedAt, row.RunID
		}
		if len(rows) < keptPushesPage {
			return kept, nil
		}
	}
}

// PushedPackChunk is one chunk of a receive's body.
func (r *RunRepository) PushedPackChunk(ctx context.Context, receive uuid.UUID, number int) ([]byte, error) {
	body, err := sqlc.New(r.transactions.database(ctx)).PushedPackChunk(ctx, sqlc.PushedPackChunkParams{ReceiveID: receive, Number: int64(number)})
	if err != nil {
		return nil, fmt.Errorf("read chunk %d of receive %s: %w", number, receive, mapError(err))
	}
	return body, nil
}

// SweepPushedPacks removes the headers older than cut whose run no longer waits or is queued, then
// the chunks older than cut that no header names, and answers how many headers went.
func (r *RunRepository) SweepPushedPacks(ctx context.Context, cut time.Time) (int64, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	headers, err := queries.SweepPushedPacks(ctx, cut)
	if err != nil {
		return 0, fmt.Errorf("sweep the pushed packs: %w", mapError(err))
	}
	if _, err := queries.SweepPushedPackChunks(ctx, cut); err != nil {
		return headers, fmt.Errorf("sweep the chunks of pushed packs: %w", mapError(err))
	}
	return headers, nil
}
