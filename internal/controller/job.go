package controller

import (
	"context"
	"errors"
	"time"

	"github.com/govengers/jobs"
	"github.com/govengers/livewire/postgresadapter"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// QueueMaintenance is the queue of livewire's maintenance jobs.
const QueueMaintenance = "maintenance"

// The periods of the maintenance schedules: the sweeps hourly, the audit partitions daily
// (AuditStore.Maintain must run at least monthly).
const (
	sweepInterval    = time.Hour
	maintainInterval = 24 * time.Hour
)

// The kinds of livewire's maintenance jobs, which the engine never runs itself.
var (
	filterSweepKind      = jobs.NewKind[struct{}]("livewire.filters.sweep", &jobs.KindOptions{Queue: QueueMaintenance})
	idempotencySweepKind = jobs.NewKind[struct{}]("livewire.idempotency.sweep", &jobs.KindOptions{Queue: QueueMaintenance})
	auditMaintainKind    = jobs.NewKind[struct{}]("livewire.audit.maintain", &jobs.KindOptions{Queue: QueueMaintenance})
	factsMaintainKind    = jobs.NewKind[struct{}]("facts.maintain", &jobs.KindOptions{Queue: QueueMaintenance})
)

// JobController translates the maintenance jobs into calls of livewire's stores and of the fact
// records' partitions, and the housekeeping passes into calls of the HousekeepingService, so one
// replica runs them, not every engine (JOB-008, JOB-009).
type JobController struct {
	filters      *postgresadapter.FilterStore
	idempotency  *postgresadapter.IdempotencyStore
	audit        *postgresadapter.AuditStore
	housekeeping *service.HousekeepingService
	facts        *service.FactService
}

// JobControllerOptions are the dependencies of a JobController; every field is required.
type JobControllerOptions struct {
	FilterStore         *postgresadapter.FilterStore
	IdempotencyStore    *postgresadapter.IdempotencyStore
	AuditStore          *postgresadapter.AuditStore
	HousekeepingService *service.HousekeepingService
	FactService         *service.FactService
}

// NewJobController fails without one of the stores, the HousekeepingService or the FactService.
func NewJobController(options *JobControllerOptions) (*JobController, error) {
	if options == nil || options.FilterStore == nil || options.IdempotencyStore == nil || options.AuditStore == nil ||
		options.HousekeepingService == nil || options.FactService == nil {
		return nil, errors.New("controller: JobControllerOptions needs the three stores, the HousekeepingService and the FactService")
	}
	return &JobController{
		filters: options.FilterStore, idempotency: options.IdempotencyStore, audit: options.AuditStore,
		housekeeping: options.HousekeepingService, facts: options.FactService,
	}, nil
}

// ScheduleOptions are the times of the schedules that are configuration: the daily ones run at a
// wall-clock time.
type ScheduleOptions struct {
	// HousekeepingAt is the daily housekeeping pass's time (B75), jobs.DailyAt's Next.
	HousekeepingAt func(now time.Time) time.Time
	// FactsAt is the daily maintenance of the fact records' partitions and their catch-up (B41).
	FactsAt func(now time.Time) time.Time
	// KeepsPushes schedules the sweep of the kept bodies of pushes (B167), of a server with
	// standbys alone.
	KeepsPushes bool
}

// Schedules are the maintenance jobs, the fact records' maintenance and the housekeeping pass every worker enqueues once per
// period with every other worker (JOB-009); pass them as WorkerOptions.Schedules.
func Schedules(options *ScheduleOptions) []jobs.Schedule {
	schedules := []jobs.Schedule{
		{Name: filterSweepKind.Name(), Next: jobs.Every(sweepInterval), Job: filterSweepKind.New(struct{}{}, nil)},
		{Name: idempotencySweepKind.Name(), Next: jobs.Every(sweepInterval), Job: idempotencySweepKind.New(struct{}{}, nil)},
		{Name: auditMaintainKind.Name(), Next: jobs.Every(maintainInterval), Job: auditMaintainKind.New(struct{}{}, nil)},
		{
			Name: model.HousekeepingPassKind.Name(), Next: options.HousekeepingAt,
			Job: model.HousekeepingPassKind.New(model.HousekeepingPass{Daily: true}, &jobs.EnqueueOptions{UniqueKey: model.HousekeepingDailyPassKey}),
		},
		{Name: factsMaintainKind.Name(), Next: options.FactsAt, Job: factsMaintainKind.New(struct{}{}, nil)},
		{Name: model.BlobTotalKind.Name(), Next: jobs.Every(model.BlobTotalInterval), Job: model.BlobTotalKind.New(struct{}{}, nil)},
		{Name: model.CacheBoundKind.Name(), Next: jobs.Every(model.CacheBoundInterval), Job: model.CacheBoundKind.New(struct{}{}, nil)},
	}
	if options.KeepsPushes {
		schedules = append(schedules, jobs.Schedule{Name: model.PushedPackSweepKind.Name(), Next: jobs.Every(model.PushedPackSweepInterval), Job: model.PushedPackSweepKind.New(struct{}{}, nil)})
	}
	return schedules
}

// Register registers the handler of every job kind on the worker.
func (c *JobController) Register(worker *jobs.Worker) error {
	return errors.Join(
		jobs.Handle(worker, filterSweepKind, maintenance(func(ctx context.Context) error {
			_, err := c.filters.Sweep(ctx)
			return err
		})),
		jobs.Handle(worker, idempotencySweepKind, maintenance(func(ctx context.Context) error {
			_, err := c.idempotency.Sweep(ctx)
			return err
		})),
		jobs.Handle(worker, auditMaintainKind, maintenance(c.audit.Maintain)),
		jobs.Handle(worker, factsMaintainKind, maintenance(c.facts.Housekeep)),
		jobs.Handle(worker, model.HousekeepingPassKind, func(ctx context.Context, job *jobs.Job[model.HousekeepingPass]) error {
			return c.housekeeping.PassOf(ctx, job.Payload)
		}),
		jobs.Handle(worker, model.CollectionKind, func(ctx context.Context, job *jobs.Job[model.CollectionPayload]) error {
			return c.housekeeping.Collect(ctx, job.Payload)
		}),
		jobs.Handle(worker, model.BlobTotalKind, maintenance(c.housekeeping.KeepBlobTotal)),
		jobs.Handle(worker, model.CacheBoundKind, maintenance(c.housekeeping.BoundCaches)),
		jobs.Handle(worker, model.PushedPackSweepKind, maintenance(c.housekeeping.SweepPushedPacks)),
		jobs.Handle(worker, model.ConsolidationKind, func(ctx context.Context, job *jobs.Job[model.ConsolidationPayload]) error {
			return c.housekeeping.Consolidate(ctx, job.Payload.ProjectID)
		}),
	)
}

// maintenance is the handler of a maintenance job: the work itself, which is idempotent.
func maintenance(work func(ctx context.Context) error) func(ctx context.Context, job *jobs.Job[struct{}]) error {
	return func(ctx context.Context, _ *jobs.Job[struct{}]) error {
		return work(ctx)
	}
}
