package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/query"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// runSQL is what the filterable reads of runs read from: the run with its project's name, which
// never changes, so the reads list only the runs table as live.
var runSQL = &query.ResourceSQL{From: "runs JOIN projects ON projects.id = runs.project_id", IDColumn: "runs.id"}

// RunFields are the fields of the runs resource: the API names and the SQL that reads them.
func RunFields() query.Fields {
	return query.Fields{
		{Name: "id", Type: query.TypeUUID, SQL: "runs.id", Filter: true, Sort: true},
		{Name: "project", Type: query.TypeText, SQL: "projects.name", Filter: true, Sort: true, Search: true},
		{Name: "recipe", Type: query.TypeText, SQL: "runs.recipe", Filter: true, Sort: true, Search: true},
		{Name: "state", Type: query.TypeEnum, SQL: "runs.state", Enum: enumValues(model.RunStates()), Filter: true, Sort: true},
		{Name: "verdict", Type: query.TypeEnum, SQL: "runs.verdict", Enum: enumValues(model.Verdicts()), Filter: true, Sort: true, Nullable: true},
		{Name: "commit", Type: query.TypeText, SQL: "runs.commit_hash", Filter: true, Nullable: true},
		{Name: "requestedBy", Type: query.TypeUUID, SQL: "runs.requested_by", Filter: true},
		{Name: "createdAt", Type: query.TypeTime, SQL: "runs.created_at", Filter: true, Sort: true},
		{Name: "finishedAt", Type: query.TypeTime, SQL: "runs.finished_at", Filter: true, Sort: true, Nullable: true},
	}
}

// RunRepository stores runs.
type RunRepository struct {
	transactions transactions
}

// RunRepositoryOptions are the dependencies of a RunRepository; both are required.
type RunRepositoryOptions struct {
	Pool    *pgxpool.Pool
	Auditor Auditor
}

// NewRunRepository fails without the pool or the auditor.
func NewRunRepository(options *RunRepositoryOptions) (*RunRepository, error) {
	if options == nil {
		return nil, errors.New("run repository: options are required")
	}
	created, err := newTransactions(options.Pool, options.Auditor)
	if err != nil {
		return nil, err
	}
	return &RunRepository{transactions: created}, nil
}

// List reads one page of runs under the query's filter, sort and page.
func (r *RunRepository) List(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Run], error) {
	page, err := postgresadapter.ListPage(ctx, r.transactions.pool, runSQL, listQuery, hydrateRuns)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return page, nil
}

// Get reads the one run the query names, or model.ErrNotFound.
func (r *RunRepository) Get(ctx context.Context, listQuery *query.ListQuery) (*model.Run, error) {
	page, err := r.List(ctx, listQuery)
	if err != nil {
		return nil, err
	}
	if len(page.Items) == 0 {
		return nil, model.ErrNotFound
	}
	return &page.Items[0], nil
}

// NewRunParameters is what Create writes: the run, who requested it and, for a run that waits
// for its push, the hash of its push token.
type NewRunParameters struct {
	ProjectID     uuid.UUID
	Recipe        string
	State         model.RunState
	Commit        *string
	PushTokenHash []byte
	RequestedBy   uuid.UUID
}

// Create stores a requested run and answers it.
func (r *RunRepository) Create(ctx context.Context, parameters NewRunParameters) (*model.Run, error) {
	var created *model.Run
	change := Change{Operation: "requestRun", Parameters: map[string]string{"recipe": parameters.Recipe}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		id, err := queries.InsertRun(ctx, sqlc.InsertRunParams{
			ProjectID: parameters.ProjectID, Recipe: parameters.Recipe, State: string(parameters.State),
			CommitHash: parameters.Commit, PushTokenHash: parameters.PushTokenHash, RequestedBy: parameters.RequestedBy,
		})
		if err != nil {
			return err
		}
		created, err = lockRun(ctx, queries, id)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("create a run of recipe %q: %w", parameters.Recipe, mapError(err))
	}
	return created, nil
}

// Move locks a run, asks move for its next state and writes it, all in one transaction
// (DAT-008); the database records the time the run entered the state. operation names the move
// in the audit row of a move outside the engine.
func (r *RunRepository) Move(ctx context.Context, id uuid.UUID, operation string, move func(current model.Run) (model.Run, error)) (*model.Run, error) {
	var moved *model.Run
	change := Change{Operation: operation, Parameters: map[string]string{"id": id.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		current, err := lockRun(ctx, queries, id)
		if err != nil {
			return err
		}
		next, err := move(*current)
		if err != nil {
			return err
		}
		if err := queries.SaveRun(ctx, toSaveRunParameters(next)); err != nil {
			return err
		}
		moved, err = lockRun(ctx, queries, id)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("move run %s: %w", id, mapError(err))
	}
	return moved, nil
}

func lockRun(ctx context.Context, queries *sqlc.Queries, id uuid.UUID) (*model.Run, error) {
	row, err := queries.LockRun(ctx, id)
	if err != nil {
		return nil, err
	}
	return toRun(row.Run, row.Project), nil
}

func toSaveRunParameters(run model.Run) sqlc.SaveRunParams {
	parameters := sqlc.SaveRunParams{
		ID: run.ID, State: string(run.State), Summary: run.Summary, CancelledBy: run.CancelledBy,
		CommitHash: optionalText(run.Commit), TreeHash: optionalText(run.Tree), Verdict: optionalText(string(run.Verdict)),
	}
	if run.ExitCode != nil {
		parameters.ExitCode = new(int32(*run.ExitCode)) //nolint:gosec // G115: an exit code fits 32 bits
	}
	return parameters
}

// hydrateRuns reads a page's runs by id (postgresadapter.Hydrate).
func hydrateRuns(ctx context.Context, database postgresadapter.DBTX, rows []postgresadapter.PageRow) (map[uuid.UUID]model.Run, error) {
	found, err := sqlc.New(database).ListRunsByIDs(ctx, postgresadapter.PageIDs(rows))
	if err != nil {
		return nil, err
	}
	runs := make(map[uuid.UUID]model.Run, len(found))
	for _, row := range found {
		runs[row.Run.ID] = *toRun(row.Run, row.Project)
	}
	return runs, nil
}

func toRun(row sqlc.Run, project string) *model.Run {
	run := &model.Run{
		ID: row.ID, ProjectID: row.ProjectID, Project: project, Recipe: row.Recipe, State: model.RunState(row.State),
		Summary: row.Summary, RequestedBy: row.RequestedBy, CancelledBy: row.CancelledBy, CreatedAt: row.CreatedAt,
		QueuedAt: row.QueuedAt, StartedAt: row.StartedAt, FinishedAt: row.FinishedAt, CancelledAt: row.CancelledAt,
	}
	if row.Verdict != nil {
		run.Verdict = model.Verdict(*row.Verdict)
	}
	if row.CommitHash != nil {
		run.Commit = *row.CommitHash
	}
	if row.TreeHash != nil {
		run.Tree = *row.TreeHash
	}
	if row.ExitCode != nil {
		run.ExitCode = new(int(*row.ExitCode))
	}
	return run
}

func optionalText(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

func enumValues[T ~string](values []T) []string {
	texts := make([]string, 0, len(values))
	for _, value := range values {
		texts = append(texts, string(value))
	}
	return texts
}
