package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// CopiesRepository reads what the record names of the files a replica copies (B166). Like the
// leadership's reads its methods run on a connection of the leadership, which a standby has too.
type CopiesRepository struct{}

// NewCopiesRepository has no dependencies: the connection comes with each call.
func NewCopiesRepository() *CopiesRepository { return &CopiesRepository{} }

// NamedBlobs answers which of these hashes a run of the project names.
func (r *CopiesRepository) NamedBlobs(ctx context.Context, connection *pgx.Conn, project uuid.UUID, hashes []string) ([]string, error) {
	named, err := sqlc.New(connection).ListNamedBlobs(ctx, sqlc.ListNamedBlobsParams{ProjectID: project, Hashes: hashes})
	if err != nil {
		return nil, fmt.Errorf("read the named files: %w", mapError(err))
	}
	return named, nil
}

// KeptLogs answers which of these runs, builds and units are there with their files not pruned.
func (r *CopiesRepository) KeptLogs(ctx context.Context, connection *pgx.Conn, ids []uuid.UUID) ([]uuid.UUID, error) {
	rows, err := sqlc.New(connection).ListRunFiles(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("read the runs of the logs: %w", mapError(err))
	}
	var kept []uuid.UUID
	for _, row := range rows {
		if row.FilesPrunedAt == nil {
			kept = append(kept, row.ID)
		}
	}
	return kept, nil
}

// LogEnds answers how the logs of these runs, builds and units stand; an id nothing has is left
// out.
func (r *CopiesRepository) LogEnds(ctx context.Context, connection *pgx.Conn, ids []uuid.UUID) ([]model.LogEnd, error) {
	rows, err := sqlc.New(connection).ListLogEnds(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("read how the logs stand: %w", mapError(err))
	}
	ends := make([]model.LogEnd, len(rows))
	for index, row := range rows {
		ends[index] = model.LogEnd{ID: row.ID, Generation: row.Generation, Over: row.Over, Length: row.LogBytes}
	}
	return ends, nil
}

// LogsOverSince answers the logs that ended within that long, those not over yet too.
func (r *CopiesRepository) LogsOverSince(ctx context.Context, connection *pgx.Conn, within time.Duration) ([]model.LogEnd, error) {
	rows, err := sqlc.New(connection).ListLogsOverSince(ctx, within.Seconds())
	if err != nil {
		return nil, fmt.Errorf("read the logs that ended: %w", mapError(err))
	}
	ends := make([]model.LogEnd, len(rows))
	for index, row := range rows {
		ends[index] = model.LogEnd{ID: row.ID, Generation: row.Generation, Over: row.Over, Length: row.LogBytes}
	}
	return ends, nil
}

// Projects answers which of these projects there are.
func (r *CopiesRepository) Projects(ctx context.Context, connection *pgx.Conn, ids []uuid.UUID) ([]uuid.UUID, error) {
	there, err := sqlc.New(connection).ListProjectIDs(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("read the projects: %w", mapError(err))
	}
	return there, nil
}

// WantedFile is a file between agents the record names, under one run that names it.
type WantedFile struct {
	Run, Project uuid.UUID
	Name, SHA256 string
	Bytes        int64
}

// WantedFiles is one page of the files the record names, after the last one of the page before,
// the zero value at the start; an empty page is the end.
func (r *CopiesRepository) WantedFiles(ctx context.Context, connection *pgx.Conn, after WantedFile) ([]WantedFile, error) {
	rows, err := sqlc.New(connection).ListWantedFiles(ctx, sqlc.ListWantedFilesParams{AfterRun: after.Run, AfterName: after.Name})
	if err != nil {
		return nil, fmt.Errorf("read the named files: %w", mapError(err))
	}
	page := make([]WantedFile, len(rows))
	for index, row := range rows {
		page[index] = WantedFile{Run: row.RunID, Project: row.ProjectID, Name: row.Name, SHA256: row.Sha256, Bytes: row.Bytes}
	}
	return page, nil
}
