package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/query"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// topRunSQL is runSQL without the parts of split runs (design B136): the list of runs shows a
// split run, not the runs it is made of.
var topRunSQL = &query.ResourceSQL{
	From:     "(SELECT * FROM runs WHERE parent_run IS NULL) AS runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id",
	IDColumn: "runs.id",
}

// ListTopLevel is List without the parts of split runs.
func (r *RunRepository) ListTopLevel(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Run], error) {
	page, err := postgresadapter.ListPage(ctx, r.transactions.pool, topRunSQL, listQuery, hydrateRuns)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return page, nil
}

// Queue moves a run to queued as move says, and, in the same transaction, begins a split run
// (design B136): it runs at once, and its parts are inserted queued, in declared order, at the
// commit commitOf names. A split run whose declaration makes no runs is ended as unreadable says
// instead. Queueing a run of a line replaces the older ones that have not started, or finds this
// one replaced already (B142). A repeat of the queue writes nothing and answers the run, also one that lost its
// guarded statement to the first (B66).
func (r *RunRepository) Queue(ctx context.Context, id uuid.UUID, move func(current model.Run) (model.Run, error), commitOf func(run model.Run) (string, error), unreadable func(current model.Run) (model.Run, error)) (*model.Run, error) {
	var queued *model.Run
	audited := map[string]string{"id": id.String()}
	change := Change{Operation: "queueRun", Parameters: audited}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		current, next, err := decideMove(ctx, queries, id, move)
		if err != nil {
			return err
		}
		if next.State == current.State {
			queued = current
			return errNoChange
		}
		if next, err = lineMove(ctx, queries, *current, next); err != nil {
			return err
		}
		written, err := writeMove(ctx, queries, next, *current, toMoveRunParameters(next, *current))
		if err != nil {
			return err
		}
		if written == 0 {
			if queued, err = retryLostMove(ctx, queries, id, move); err != nil {
				return err
			}
			return errNoChange
		}
		if queued, err = getRun(ctx, queries, id); err != nil {
			return err
		}
		if queued, err = beginSplit(ctx, queries, *queued, commitOf, unreadable); err != nil {
			return err
		}
		return supersede(ctx, queries, next, audited)
	})
	if err != nil {
		return nil, fmt.Errorf("queue run %s: %w", id, mapError(err))
	}
	return queued, nil
}

// beginSplit sets the queued split run running and inserts its parts, or ends it as unreadable
// says when its declaration makes none. Any other run is answered as it is.
func beginSplit(ctx context.Context, queries *sqlc.Queries, queued model.Run, commitOf func(run model.Run) (string, error), unreadable func(current model.Run) (model.Run, error)) (*model.Run, error) {
	if !queued.Split() || queued.State != model.RunStateQueued {
		return &queued, nil
	}
	if len(queued.PartRuns("")) == 0 {
		return moveWithin(ctx, queries, queued.ID, unreadable)
	}
	commit, err := commitOf(queued)
	if err != nil {
		return nil, err
	}
	begun, err := moveWithin(ctx, queries, queued.ID, model.Run.Begun)
	if err != nil {
		return nil, err
	}
	return begun, insertPartRuns(ctx, queries, begun.PartRuns(commit))
}

func insertPartRuns(ctx context.Context, queries *sqlc.Queries, parts []model.Run) error {
	for _, part := range parts {
		id, err := uuid.NewV7() // ascending within the process: the declared order
		if err != nil {
			return fmt.Errorf("make a run id: %w", err)
		}
		parameters := sqlc.InsertPartRunParams{
			ID: id, ProjectID: part.ProjectID, Recipe: part.Recipe.Name, Command: part.Recipe.Command,
			TimeoutSeconds: int32(part.Recipe.Timeout / time.Second), //nolint:gosec // G115: model.Part bounds the timeout to a day
			Kind:           string(part.Recipe.Kind), Image: part.Image, CommitHash: &part.Commit, TreeHash: &part.Tree,
			RequestedBy: part.RequestedBy, Fresh: part.Fresh, ParentRun: part.ParentRun, Part: &part.Part,
		}
		parameters.ShardIndex, parameters.ShardTotal = shardColumns(part.Shard)
		if totals := part.TreeTotals; totals != nil {
			parameters.TreeFiles, parameters.TreeBytes, parameters.TreeSubmodules = &totals.Files, &totals.Bytes, &totals.Submodules
		}
		if err := queries.InsertPartRun(ctx, parameters); err != nil {
			return err
		}
	}
	return nil
}

// Parts reads a split run's parts in declared order, none for any other run.
func (r *RunRepository) Parts(ctx context.Context, parent uuid.UUID) ([]model.Run, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListPartRuns(ctx, parent)
	if err != nil {
		return nil, fmt.Errorf("list the parts of run %s: %w", parent, mapError(err))
	}
	parts := make([]model.Run, 0, len(rows))
	for _, row := range rows {
		parts = append(parts, *withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName))
	}
	return parts, nil
}

// SplitRunsBatch is the most split runs one call of WithParts reads.
const SplitRunsBatch = 100

// WithParts reads the runs of at most SplitRunsBatch ids and the parts of each, in declared
// order, in two reads whatever their number.
func (r *RunRepository) WithParts(ctx context.Context, ids []uuid.UUID) ([]model.Run, map[uuid.UUID][]model.Run, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	rows, err := queries.ListRunsByID(ctx, ids)
	if err != nil {
		return nil, nil, fmt.Errorf("list %d runs: %w", len(ids), mapError(err))
	}
	partRows, err := queries.ListPartRunsOf(ctx, ids)
	if err != nil {
		return nil, nil, fmt.Errorf("list the parts of %d runs: %w", len(ids), mapError(err))
	}
	runs := make([]model.Run, 0, len(rows))
	for _, row := range rows {
		runs = append(runs, *withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName))
	}
	parts := make(map[uuid.UUID][]model.Run, len(runs))
	for _, row := range partRows {
		part := *withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName)
		parts[*part.ParentRun] = append(parts[*part.ParentRun], part)
	}
	return runs, parts, nil
}

// MarkPartMerged records that an ended part is in its split run's log (design B138); a part
// marked already is left as it is.
func (r *RunRepository) MarkPartMerged(ctx context.Context, part uuid.UUID) error {
	change := Change{Operation: "mergePart", Parameters: map[string]string{"id": part.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		written, err := queries.MarkPartMerged(ctx, part)
		if err == nil && written == 0 {
			return errNoChange
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("mark part %s merged: %w", part, mapError(err))
	}
	return nil
}

// splitRunsPage is one page of SplitRunsDue.
const splitRunsPage = 1000

// SplitRunsDue answers every split run that is running, and every ended one with an open part.
func (r *RunRepository) SplitRunsDue(ctx context.Context) ([]uuid.UUID, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	var due []uuid.UUID
	after := uuid.Nil
	for {
		page, err := queries.ListSplitRunsDue(ctx, sqlc.ListSplitRunsDueParams{After: after, Maximum: splitRunsPage})
		if err != nil {
			return nil, fmt.Errorf("list the split runs due: %w", mapError(err))
		}
		due = append(due, page...)
		if len(page) < splitRunsPage {
			return due, nil
		}
		after = page[len(page)-1]
	}
}

// partsColumn is a recipe's parts declaration as its column stores it, nil for none.
func partsColumn(recipe model.Recipe) []byte {
	if recipe.Parts == nil {
		return nil
	}
	return []byte(model.CanonicalParts(recipe.Parts))
}

// partsOf reads a stored parts declaration, nil for none. One that does not decode reads as an
// empty declaration, as unitsOf does.
func partsOf(column []byte) []model.Part {
	if column == nil {
		return nil
	}
	parts, err := model.ParseParts(column)
	if err != nil {
		return []model.Part{}
	}
	return parts
}

// shardColumns are a shard's columns, null for a run that is no shard.
func shardColumns(shard model.Shard) (index, total *int32) {
	if shard.Total == 0 {
		return nil, nil
	}
	return new(int32(shard.Index)), new(int32(shard.Total)) //nolint:gosec // G115: model bounds the shards to 32
}
