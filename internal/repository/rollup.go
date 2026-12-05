package repository

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// Bounds of the rollups' reads and deletes: the rows one delete of the expired days removes, one
// read of the loop states, and the marked days a pass reads.
const (
	rollupDeleteBatch = 10_000
	loopStatesPage    = 1000
	maximumDirtyDays  = 10_000
	// defaultFactsPage is one read of a day's facts: a day of any size is read whole, a page at a time.
	defaultFactsPage = 10_000
)

// RollupRepository keeps the Insights page's rollups (design B118): per day of the server's time
// zone and per scope, what the fact records add up to, and the fix loops' state.
type RollupRepository struct {
	transactions transactions
	factsPage    int32
}

// RollupRepositoryOptions are the dependencies of a RollupRepository.
type RollupRepositoryOptions struct {
	Pool *pgxpool.Pool // required
	// FactsPage is the facts one read of a day answers; 0 is 10 000.
	FactsPage int32
}

// NewRollupRepository fails without the pool.
func NewRollupRepository(options *RollupRepositoryOptions) (*RollupRepository, error) {
	if options == nil || options.Pool == nil {
		return nil, errors.New("rollup repository: Pool is required")
	}
	return &RollupRepository{transactions: transactions{pool: options.Pool}, factsPage: cmp.Or(options.FactsPage, defaultFactsPage)}, nil
}

// FactsOfDay answers the facts of the runs that ended from starts until ends, per project and
// recipe in order of their end: the UTC partitions the day spans, then its instants; every one, a
// page at a time.
func (r *RollupRepository) FactsOfDay(ctx context.Context, starts, ends time.Time) ([]model.RollupFact, error) {
	var facts []model.RollupFact
	after := model.RollupFact{}
	for {
		rows, err := sqlc.New(r.transactions.pool).ListRollupFacts(ctx, sqlc.ListRollupFactsParams{
			FirstUtcDay: dateOf(starts.UTC()), LastUtcDay: dateOf(ends.Add(-time.Nanosecond).UTC()), DayStarts: starts, DayEnds: ends,
			AfterProjectID: after.ProjectID, AfterRecipe: after.Recipe, AfterFinishedAt: after.FinishedAt, AfterRunID: after.RunID, Maximum: r.factsPage,
		})
		if err != nil {
			return nil, fmt.Errorf("the facts from %s: %w", starts.Format(time.RFC3339), err)
		}
		for _, row := range rows {
			facts = append(facts, toRollupFact(row))
		}
		if len(rows) < int(r.factsPage) {
			return facts, nil
		}
		after = facts[len(facts)-1]
	}
}

// LoopStatesBefore answers each project's recipe's fix loop at the end of the latest day before
// day that changed it, every one, a page at a time.
func (r *RollupRepository) LoopStatesBefore(ctx context.Context, day time.Time) ([]model.LoopState, error) {
	var states []model.LoopState
	after := model.LoopKey{}
	for {
		rows, err := sqlc.New(r.transactions.pool).ListLoopStatesBefore(ctx, sqlc.ListLoopStatesBeforeParams{
			Day: dateOf(day), AfterProjectID: after.ProjectID, AfterRecipe: after.Recipe, Maximum: loopStatesPage,
		})
		if err != nil {
			return nil, fmt.Errorf("the fix loops before %s: %w", day.Format(time.DateOnly), err)
		}
		for _, row := range rows {
			states = append(states, model.LoopState{
				LoopKey: model.LoopKey{ProjectID: row.ProjectID, Recipe: row.Recipe}, Project: row.Project, OpenSince: row.OpenSince,
			})
		}
		if len(rows) < loopStatesPage {
			return states, nil
		}
		after = states[len(states)-1].LoopKey
	}
}

// DirtyDay is a UTC day whose facts changed since its rollups were computed (B118), with the
// mark a pass read: only that mark is cleared.
type DirtyDay struct {
	UTCDay   time.Time // the date, at midnight UTC
	MarkedAt time.Time
}

// Ends is when the UTC day ends.
func (d DirtyDay) Ends() time.Time { return d.UTCDay.AddDate(0, 0, 1) }

// DirtyDays answers the days marked, oldest first; past maximumDirtyDays it fails rather than
// leave some unseen.
func (r *RollupRepository) DirtyDays(ctx context.Context) ([]DirtyDay, error) {
	rows, err := sqlc.New(r.transactions.pool).ListRollupDirtyDays(ctx)
	if err != nil {
		return nil, fmt.Errorf("the days due for their rollups: %w", err)
	}
	if len(rows) == maximumDirtyDays {
		return nil, fmt.Errorf("the days due for their rollups: more than %d", maximumDirtyDays)
	}
	days := make([]DirtyDay, 0, len(rows))
	for _, row := range rows {
		days = append(days, DirtyDay{UTCDay: row.UtcDay.Time, MarkedAt: row.MarkedAt})
	}
	return days, nil
}

// ReplaceDay writes a day's rollups and loop states in place of those it had, and clears the
// marks of cleared (the dirty days whose last overlapped day this is), in one transaction: a live
// read of the rollups sees the day before or after, never half of it, and a mark goes only with
// the rows it asked for.
func (r *RollupRepository) ReplaceDay(ctx context.Context, day time.Time, rollups []model.RunRollup, states []model.LoopState, cleared []DirtyDay) error {
	rows := make([]sqlc.InsertRollupParams, 0, len(rollups))
	for _, rollup := range rollups {
		row, err := toRollupRow(day, rollup)
		if err != nil {
			return err
		}
		rows = append(rows, row)
	}
	stateRows := make([]sqlc.InsertLoopStateParams, 0, len(states))
	for _, state := range states {
		stateRows = append(stateRows, sqlc.InsertLoopStateParams{
			Day: dateOf(day), ProjectID: state.ProjectID, Project: state.Project, Recipe: state.Recipe, OpenSince: state.OpenSince,
		})
	}
	err := database.InTransaction(ctx, r.transactions.pool, func(transaction pgx.Tx) error {
		queries := sqlc.New(transaction)
		if err := queries.DeleteRollupsOfDay(ctx, dateOf(day)); err != nil {
			return err
		}
		if err := queries.DeleteLoopStatesOfDay(ctx, dateOf(day)); err != nil {
			return err
		}
		var failures []error
		collect := func(_ int, err error) {
			if err != nil {
				failures = append(failures, err)
			}
		}
		queries.InsertRollup(ctx, rows).Exec(collect)
		queries.InsertLoopState(ctx, stateRows).Exec(collect)
		if err := errors.Join(failures...); err != nil {
			return err
		}
		for _, dirty := range cleared {
			if err := queries.ClearRollupDirtyDay(ctx, sqlc.ClearRollupDirtyDayParams{UtcDay: dateOf(dirty.UTCDay), MarkedAt: dirty.MarkedAt}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("write the rollups of %s: %w", day.Format(time.DateOnly), err)
	}
	return nil
}

// RollupsThrough is the last day whose rollups are final and the time zone they were computed in.
type RollupsThrough struct {
	Day      time.Time // the date, at midnight UTC
	TimeZone string
}

// Through answers the last day whose rollups are final, nil before the first.
func (r *RollupRepository) Through(ctx context.Context) (*RollupsThrough, error) {
	row, err := sqlc.New(r.transactions.pool).GetRollupsThrough(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // none yet is no error
	}
	if err != nil {
		return nil, fmt.Errorf("the rollups' last final day: %w", err)
	}
	return &RollupsThrough{Day: row.Day.Time, TimeZone: row.TimeZone}, nil
}

// SetThrough records day as the last whose rollups are final, computed in timeZone.
func (r *RollupRepository) SetThrough(ctx context.Context, day time.Time, timeZone string) error {
	if err := sqlc.New(r.transactions.pool).SetRollupsThrough(ctx, sqlc.SetRollupsThroughParams{Day: dateOf(day), TimeZone: timeZone}); err != nil {
		return fmt.Errorf("record the rollups' last final day: %w", err)
	}
	return nil
}

// Rollups answers one scope's rollups of the days from first to last, in order of the day: every
// project's for project "", else that project's. A live read runs it in its own transaction.
func (r *RollupRepository) Rollups(ctx context.Context, project string, first, last time.Time) ([]model.RunRollup, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	var rows []sqlc.RunRollup
	var err error
	if project == "" {
		rows, err = queries.ListRollupsOfEveryProject(ctx, sqlc.ListRollupsOfEveryProjectParams{FirstDay: dateOf(first), LastDay: dateOf(last)})
	} else {
		rows, err = queries.ListRollupsOfProject(ctx, sqlc.ListRollupsOfProjectParams{Project: project, FirstDay: dateOf(first), LastDay: dateOf(last)})
	}
	if err != nil {
		return nil, fmt.Errorf("the rollups from %s: %w", first.Format(time.DateOnly), err)
	}
	rollups := make([]model.RunRollup, 0, len(rows))
	for _, row := range rows {
		rollup, err := toRollup(row, first.Location())
		if err != nil {
			return nil, err
		}
		rollups = append(rollups, rollup)
	}
	return rollups, nil
}

// DeleteBefore deletes the rollups of the days before day and the loop states before it that a
// later state replaced, a batch at a time; it answers how many rows went.
func (r *RollupRepository) DeleteBefore(ctx context.Context, day time.Time) (int64, error) {
	queries := sqlc.New(r.transactions.pool)
	var deleted int64
	for _, remove := range []func(context.Context, pgtype.Date) (int64, error){queries.DeleteRollupsBefore, queries.DeleteLoopStatesBefore} {
		for {
			count, err := remove(ctx, dateOf(day))
			if err != nil {
				return deleted, fmt.Errorf("delete the rollups before %s: %w", day.Format(time.DateOnly), err)
			}
			deleted += count
			if count < rollupDeleteBatch {
				break
			}
		}
	}
	return deleted, nil
}

// dateOf is the calendar day of t, as written to a date column: t's own date, whatever its zone.
func dateOf(t time.Time) pgtype.Date {
	return pgtype.Date{Time: time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC), Valid: true}
}

func toRollupFact(row sqlc.ListRollupFactsRow) model.RollupFact {
	stages := map[model.Stage]int64{}
	for stage, milliseconds := range map[model.Stage]*int64{
		model.StageRequest: row.RequestMilliseconds, model.StagePush: row.PushMilliseconds, model.StageIntake: row.IntakeMilliseconds,
		model.StageQueue: row.QueueMilliseconds, model.StageSlot: row.SlotMilliseconds, model.StageCheckout: row.CheckoutMilliseconds,
		model.StagePrepare: row.PrepareMilliseconds, model.StageImage: row.ImageMilliseconds, model.StageNetwork: row.NetworkMilliseconds,
		model.StageContainer: row.ContainerMilliseconds, model.StageEvents: row.EventsMilliseconds, model.StageStart: row.StartMilliseconds,
		model.StageLaunch: row.LaunchMilliseconds, model.StageCommand: row.CommandMilliseconds, model.StageRemove: row.RemoveMilliseconds,
		model.StageAssign: row.AssignMilliseconds, model.StageDeliver: row.DeliverMilliseconds, model.StageReport: row.ReportMilliseconds,
		model.StageRecord: row.RecordMilliseconds,
	} {
		if milliseconds != nil {
			stages[stage] = *milliseconds
		}
	}
	var saved int64
	if row.SavedSeconds != nil {
		saved = *row.SavedSeconds
	}
	return model.RollupFact{
		RunID: row.RunID, FinishedAt: row.FinishedAt, ProjectID: row.ProjectID, Project: row.Project, Recipe: row.Recipe,
		Verdict: model.Verdict(row.Verdict), Replayed: row.Replayed, SavedSeconds: saved, VerdictMilliseconds: row.VerdictMilliseconds,
		Stages: stages,
	}
}

func toRollupRow(day time.Time, rollup model.RunRollup) (sqlc.InsertRollupParams, error) {
	stages, err := json.Marshal(rollup.Stages)
	if err != nil {
		return sqlc.InsertRollupParams{}, fmt.Errorf("the stages of the rollup of %s: %w", day.Format(time.DateOnly), err)
	}
	return sqlc.InsertRollupParams{
		Day: dateOf(day), ProjectID: rollup.ProjectID, Project: rollup.Project, Runs: int64(rollup.Runs), Green: int64(rollup.Green),
		Red: int64(rollup.Red), Errored: int64(rollup.Errored), Replayed: int64(rollup.Replayed), SavedSeconds: rollup.SavedSeconds,
		TimeToVerdictMedianMs: rollup.TimeToVerdictMedianMs, TimeToVerdictP90Ms: rollup.TimeToVerdictP90Ms, Stages: stages,
		FixLoops: int64(rollup.FixLoops), FixLoopSeconds: rollup.FixLoopSeconds, FixLoopMedianSeconds: rollup.FixLoopMedianSeconds,
		AbandonedLoops: int64(rollup.AbandonedLoops),
	}, nil
}

// toRollup reads a rollup row; its day is midnight of that date in location, the read's time zone.
func toRollup(row sqlc.RunRollup, location *time.Location) (model.RunRollup, error) {
	stages := map[model.Stage]model.StageTotal{}
	if err := json.Unmarshal(row.Stages, &stages); err != nil {
		return model.RunRollup{}, fmt.Errorf("the stages of the rollup of %s: %w", row.Day.Time.Format(time.DateOnly), err)
	}
	day := row.Day.Time
	return model.RunRollup{
		Day: time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, location), ProjectID: row.ProjectID, Project: row.Project,
		Runs: int(row.Runs), Green: int(row.Green), Red: int(row.Red), Errored: int(row.Errored), Replayed: int(row.Replayed),
		SavedSeconds: row.SavedSeconds, TimeToVerdictMedianMs: row.TimeToVerdictMedianMs, TimeToVerdictP90Ms: row.TimeToVerdictP90Ms,
		Stages: stages, FixLoops: int(row.FixLoops), FixLoopSeconds: row.FixLoopSeconds, FixLoopMedianSeconds: row.FixLoopMedianSeconds,
		AbandonedLoops: int(row.AbandonedLoops),
	}, nil
}
