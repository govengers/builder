package controller

import (
	"context"
	"errors"
	"time"

	"github.com/govengers/jobs"
	"github.com/govengers/livewire/postgresadapter"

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
// records' partitions, so one replica runs them, not every engine (JOB-008, JOB-009).
type JobController struct {
	filters     *postgresadapter.FilterStore
	idempotency *postgresadapter.IdempotencyStore
	audit       *postgresadapter.AuditStore
	facts       *service.FactService
}

// JobControllerOptions are the dependencies of a JobController; every field is required.
type JobControllerOptions struct {
	FilterStore      *postgresadapter.FilterStore
	IdempotencyStore *postgresadapter.IdempotencyStore
	AuditStore       *postgresadapter.AuditStore
	FactService      *service.FactService
}

// NewJobController fails without one of the stores or the FactService.
func NewJobController(options *JobControllerOptions) (*JobController, error) {
	if options == nil || options.FilterStore == nil || options.IdempotencyStore == nil || options.AuditStore == nil || options.FactService == nil {
		return nil, errors.New("controller: JobControllerOptions needs the three stores and the FactService")
	}
	return &JobController{filters: options.FilterStore, idempotency: options.IdempotencyStore, audit: options.AuditStore, facts: options.FactService}, nil
}

// Schedules are the maintenance jobs every worker enqueues once per period with every other
// worker (JOB-009); pass them as WorkerOptions.Schedules.
func Schedules() []jobs.Schedule {
	return []jobs.Schedule{
		{Name: filterSweepKind.Name(), Next: jobs.Every(sweepInterval), Job: filterSweepKind.New(struct{}{}, nil)},
		{Name: idempotencySweepKind.Name(), Next: jobs.Every(sweepInterval), Job: idempotencySweepKind.New(struct{}{}, nil)},
		{Name: auditMaintainKind.Name(), Next: jobs.Every(maintainInterval), Job: auditMaintainKind.New(struct{}{}, nil)},
		{Name: factsMaintainKind.Name(), Next: jobs.Every(maintainInterval), Job: factsMaintainKind.New(struct{}{}, nil)},
	}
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
	)
}

// maintenance is the handler of a maintenance job: the work itself, which is idempotent.
func maintenance(work func(ctx context.Context) error) func(ctx context.Context, job *jobs.Job[struct{}]) error {
	return func(ctx context.Context, _ *jobs.Job[struct{}]) error {
		return work(ctx)
	}
}
