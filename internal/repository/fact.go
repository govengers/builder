package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// missingFactsPage bounds one read of the finished runs without a fact.
const missingFactsPage = 500

// FactRepository writes the fact records of finished runs (design B41) into run_facts, one
// partition per UTC day, and keeps its partitions.
type FactRepository struct {
	pool *pgxpool.Pool
}

// FactRepositoryOptions are the dependencies of a FactRepository.
type FactRepositoryOptions struct {
	Pool *pgxpool.Pool // required
}

// NewFactRepository fails without the pool.
func NewFactRepository(options *FactRepositoryOptions) (*FactRepository, error) {
	if options == nil || options.Pool == nil {
		return nil, errors.New("fact repository: Pool is required")
	}
	return &FactRepository{pool: options.Pool}, nil
}

// Record writes the facts of the finished runs among runs in one round trip (B5); a run that is
// not finished gets none, a fact that exists stays. It answers how many runs were finished.
func (r *FactRepository) Record(ctx context.Context, runs []model.Run) (int, error) {
	facts := make([]sqlc.InsertRunFactParams, 0, len(runs))
	for _, run := range runs {
		if run.State == model.RunStateFinished && run.FinishedAt != nil {
			facts = append(facts, toFact(run))
		}
	}
	if len(facts) == 0 {
		return 0, nil
	}
	var failures []error
	sqlc.New(r.pool).InsertRunFact(ctx, facts).Exec(func(_ int, err error) {
		if err != nil {
			failures = append(failures, err)
		}
	})
	if err := errors.Join(failures...); err != nil {
		return 0, fmt.Errorf("record %d run facts: %w", len(facts), err)
	}
	return len(facts), nil
}

// Missing answers runs that finished since then without a fact, at most a page of them, oldest
// first, after the run after (a zero run for the first page).
func (r *FactRepository) Missing(ctx context.Context, since time.Time, after model.Run) ([]model.Run, error) {
	afterFinishedAt := since
	if after.FinishedAt != nil {
		afterFinishedAt = *after.FinishedAt
	}
	rows, err := sqlc.New(r.pool).ListRunsWithoutFacts(ctx, sqlc.ListRunsWithoutFactsParams{
		Since: since, AfterFinishedAt: afterFinishedAt, AfterID: after.ID, Maximum: missingFactsPage,
	})
	if err != nil {
		return nil, fmt.Errorf("runs without facts since %s: %w", since.Format(time.RFC3339), err)
	}
	runs := make([]model.Run, 0, len(rows))
	for _, row := range rows {
		runs = append(runs, *toRun(row.Run, row.Project))
	}
	return runs, nil
}

// maintenanceStatementTimeout bounds one maintenance, its lock waits bounded inside it (5 s).
const maintenanceStatementTimeout = "60s"

// Maintain creates the partitions of today and the days ahead and drops at most maximumDrops days
// past the retention (builder_run_facts_maintain), in a transaction whose statement is bounded. It
// answers false when another maintenance held the lock and this one did nothing.
func (r *FactRepository) Maintain(ctx context.Context, daysAhead, retentionDays, maximumDrops int) (bool, error) {
	var maintained bool
	err := pgx.BeginFunc(ctx, r.pool, func(transaction pgx.Tx) error {
		if _, err := transaction.Exec(ctx, "SELECT set_config('statement_timeout', $1, true)", maintenanceStatementTimeout); err != nil {
			return err
		}
		var err error
		maintained, err = sqlc.New(transaction).MaintainRunFacts(ctx, sqlc.MaintainRunFactsParams{
			DaysAhead: int32(daysAhead), RetentionDays: int32(retentionDays), MaximumDrops: int32(maximumDrops), //nolint:gosec // G115: a few thousand days at most
		})
		return err
	})
	if err != nil {
		return false, fmt.Errorf("maintain the run facts: %w", err)
	}
	return maintained, nil
}

// toFact is the fact of a finished run: its dimensions and the measures of its stages.
func toFact(run model.Run) sqlc.InsertRunFactParams {
	finishedAt := *run.FinishedAt
	fact := sqlc.InsertRunFactParams{
		RunID: run.ID, FinishedOn: pgtype.Date{Time: finishedAt.UTC(), Valid: true}, FinishedAt: finishedAt,
		ProjectID: run.ProjectID, Project: run.Project, Recipe: run.Recipe.Name, Kind: string(run.Recipe.Kind),
		RequestedBy: run.RequestedBy, Verdict: string(run.Verdict), Replayed: false,
		ImageDigest: optionalText(run.ImageDigest), ServerVersion: optionalText(run.ServerVersion),
		PackBytes: run.Stages.PackBytes, PackObjects: run.Stages.PackObjects,
		CheckoutFiles: run.Stages.CheckoutFiles, CheckoutBytes: run.Stages.CheckoutBytes, LogBytes: run.Stages.LogBytes,
	}
	measures := map[model.Stage]**int64{
		model.StageRequest: &fact.RequestMilliseconds, model.StagePush: &fact.PushMilliseconds, model.StageIntake: &fact.IntakeMilliseconds,
		model.StageQueue: &fact.QueueMilliseconds, model.StageSlot: &fact.SlotMilliseconds, model.StageCheckout: &fact.CheckoutMilliseconds,
		model.StagePrepare: &fact.PrepareMilliseconds, model.StageImage: &fact.ImageMilliseconds, model.StageNetwork: &fact.NetworkMilliseconds,
		model.StageContainer: &fact.ContainerMilliseconds, model.StageEvents: &fact.EventsMilliseconds, model.StageStart: &fact.StartMilliseconds,
		model.StageLaunch: &fact.LaunchMilliseconds, model.StageCommand: &fact.CommandMilliseconds, model.StageRemove: &fact.RemoveMilliseconds,
		model.StageRecord: &fact.RecordMilliseconds,
	}
	for _, stage := range run.StageDurations() {
		if stage.Stage == model.StageTimeToVerdict {
			fact.VerdictMilliseconds = stage.Duration.Milliseconds()
			continue
		}
		*measures[stage.Stage] = new(stage.Duration.Milliseconds())
	}
	return fact
}
