package controller_test

import (
	"testing"

	"github.com/govengers/jobs"
	"github.com/govengers/jobs/jobstest"
	jobspostgres "github.com/govengers/jobs/postgresadapter"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

func TestMaintenanceJobsRun(t *testing.T) {
	t.Parallel()
	pool := testdatabase.Pool(t, postgres)
	filters, err := postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: pool})
	require.NoError(t, err)
	idempotency, err := postgresadapter.NewIdempotencyStore(&postgresadapter.IdempotencyStoreOptions{Pool: pool})
	require.NoError(t, err)
	audit, err := postgresadapter.NewAuditStore(&postgresadapter.AuditStoreOptions{Pool: pool})
	require.NoError(t, err)
	_, err = controller.NewJobController(&controller.JobControllerOptions{FilterStore: filters})
	require.Error(t, err)
	factRecords, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	facts, err := service.NewFactService(&service.FactServiceOptions{FactRepository: factRecords, Emitter: &testapplication.Events{}, RetentionDays: 30})
	require.NoError(t, err)
	jobController, err := controller.NewJobController(&controller.JobControllerOptions{
		FilterStore: filters, IdempotencyStore: idempotency, AuditStore: audit, FactService: facts,
	})
	require.NoError(t, err)

	store, err := jobspostgres.New(&jobspostgres.Options{Pool: pool})
	require.NoError(t, err)
	worker, err := jobs.NewWorker(&jobs.WorkerOptions{
		Store: store, Queues: map[string]jobs.QueueOptions{controller.QueueMaintenance: {Concurrency: 1}}, Schedules: controller.Schedules(),
	})
	require.NoError(t, err)
	require.NoError(t, jobController.Register(worker))

	schedules := controller.Schedules()
	prepared := make([]*jobs.PreparedJob, 0, len(schedules))
	for _, schedule := range schedules {
		prepared = append(prepared, schedule.Job)
	}
	_, err = store.Enqueue(t.Context(), pool, prepared...)
	require.NoError(t, err)
	require.Equal(t, len(schedules), jobstest.Drain(t, worker), "every maintenance job ran and succeeded")
}
