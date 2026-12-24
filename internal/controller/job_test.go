package controller_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/jobs"
	"github.com/govengers/jobs/jobstest"
	jobspostgres "github.com/govengers/jobs/postgresadapter"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// schedules are the schedules with the daily pass and the facts' maintenance at 03:30 UTC, the
// default of HOUSEKEEPING_AT.
func schedules() []jobs.Schedule {
	return controller.Schedules(&controller.ScheduleOptions{HousekeepingAt: jobs.DailyAt(3, 30, time.UTC), FactsAt: jobs.DailyAt(3, 30, time.UTC)})
}

func TestMaintenanceJobsRun(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	pool := application.Pool
	filters, err := postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: pool})
	require.NoError(t, err)
	idempotency, err := postgresadapter.NewIdempotencyStore(&postgresadapter.IdempotencyStoreOptions{Pool: pool})
	require.NoError(t, err)
	_, err = controller.NewJobController(&controller.JobControllerOptions{
		FilterStore: filters, IdempotencyStore: idempotency, AuditStore: application.Audit, HousekeepingService: application.Execution.Housekeeping,
	})
	require.Error(t, err, "the FactService is required")
	jobController, err := controller.NewJobController(&controller.JobControllerOptions{
		FilterStore: filters, IdempotencyStore: idempotency, AuditStore: application.Audit, HousekeepingService: application.Execution.Housekeeping,
		FactService: application.Facts,
	})
	require.NoError(t, err)

	store, err := jobspostgres.New(&jobspostgres.Options{Pool: pool})
	require.NoError(t, err)
	worker, err := jobs.NewWorker(&jobs.WorkerOptions{
		Store: store, Schedules: schedules(),
		Queues: map[string]jobs.QueueOptions{controller.QueueMaintenance: {Concurrency: 1}, model.QueueHousekeeping: {Concurrency: 1}},
	})
	require.NoError(t, err)
	require.NoError(t, jobController.Register(worker))

	scheduled := schedules()
	prepared := make([]*jobs.PreparedJob, 0, len(scheduled))
	for _, schedule := range scheduled {
		prepared = append(prepared, schedule.Job)
	}
	_, err = store.Enqueue(t.Context(), pool, prepared...)
	require.NoError(t, err)
	require.Equal(t, len(scheduled), jobstest.Drain(t, worker), "every maintenance job and the housekeeping pass ran and succeeded")
}

func TestTheHousekeepingPassAndTheFactsMaintenanceRunDailyAtTheirTime(t *testing.T) {
	t.Parallel()
	for _, name := range []string{model.HousekeepingPassKind.Name(), "facts.maintain"} {
		var daily jobs.Schedule
		for _, schedule := range schedules() {
			if schedule.Name == name {
				daily = schedule
			}
		}
		require.NotNil(t, daily.Next, "%s has a schedule (B41, B75)", name)
		now := time.Date(2026, 12, 3, 3, 30, 0, 0, time.UTC)
		require.Equal(t, time.Date(2026, 12, 4, 3, 30, 0, 0, time.UTC), daily.Next(now))
		require.Equal(t, time.Date(2026, 12, 3, 3, 30, 0, 0, time.UTC), daily.Next(now.Add(-time.Minute)))
	}
}

// A pass that waits to start does not absorb the scheduled daily pass: the daily one has a key of
// its own, so its long and eventual windows (B117) still run that day.
func TestAWaitingPassDoesNotAbsorbTheDailyPass(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	requested, err := application.Execution.Housekeeping.RequestPass(t.Context())
	require.NoError(t, err)
	var daily *jobs.PreparedJob
	for _, schedule := range schedules() {
		if schedule.Name == model.HousekeepingPassKind.Name() {
			daily = schedule.Job
		}
	}
	require.NotNil(t, daily)
	store, err := jobspostgres.New(&jobspostgres.Options{Pool: application.Pool})
	require.NoError(t, err)
	enqueued, err := store.Enqueue(t.Context(), application.Pool, daily)
	require.NoError(t, err)
	require.Len(t, enqueued, 1)
	require.NotEqual(t, requested, enqueued[0], "two passes wait, the daily one apart")
}

// The files' total is kept every BlobTotalInterval, between the daily passes (B144).
func TestTheFilesTotalIsKeptEveryFewMinutes(t *testing.T) {
	t.Parallel()
	var total jobs.Schedule
	for _, schedule := range schedules() {
		if schedule.Name == model.BlobTotalKind.Name() {
			total = schedule
		}
	}
	require.NotNil(t, total.Next, "the files' total has a schedule")
	now := time.Date(2026, 12, 3, 3, 30, 0, 0, time.UTC)
	require.Equal(t, now.Add(model.BlobTotalInterval), total.Next(now))
}

// The job of the files' total does what it is scheduled for: a file no run names goes (B144).
func TestTheFilesTotalsJobRemovesAFileNobodyNames(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	directory := filepath.Join(application.Execution.DataDirectory, blobs.DirectoryName, uuid.NewString())
	require.NoError(t, os.MkdirAll(directory, 0o700))
	path := filepath.Join(directory, strings.Repeat("a", 64))
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))
	before := time.Now().Add(-2 * time.Hour)
	require.NoError(t, os.Chtimes(path, before, before))
	filters, err := postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: application.Pool})
	require.NoError(t, err)
	idempotency, err := postgresadapter.NewIdempotencyStore(&postgresadapter.IdempotencyStoreOptions{Pool: application.Pool})
	require.NoError(t, err)
	jobController, err := controller.NewJobController(&controller.JobControllerOptions{
		FilterStore: filters, IdempotencyStore: idempotency, AuditStore: application.Audit, HousekeepingService: application.Execution.Housekeeping,
		FactService: application.Facts,
	})
	require.NoError(t, err)
	store, err := jobspostgres.New(&jobspostgres.Options{Pool: application.Pool})
	require.NoError(t, err)
	worker, err := jobs.NewWorker(&jobs.WorkerOptions{
		Store: store, Queues: map[string]jobs.QueueOptions{controller.QueueMaintenance: {Concurrency: 1}, model.QueueHousekeeping: {Concurrency: 1}},
	})
	require.NoError(t, err)
	require.NoError(t, jobController.Register(worker))
	_, err = store.Enqueue(t.Context(), application.Pool, model.BlobTotalKind.New(struct{}{}, nil))
	require.NoError(t, err)

	jobstest.Drain(t, worker)

	require.NoFileExists(t, path)
}

// The image caches are bounded every CacheBoundInterval, between the daily passes (B70).
func TestTheCacheBoundRunsEveryFewMinutes(t *testing.T) {
	t.Parallel()
	var bound jobs.Schedule
	for _, schedule := range schedules() {
		if schedule.Name == model.CacheBoundKind.Name() {
			bound = schedule
		}
	}
	require.NotNil(t, bound.Next, "the cache bound has a schedule")
	now := time.Date(2026, 12, 3, 3, 30, 0, 0, time.UTC)
	require.Equal(t, now.Add(model.CacheBoundInterval), bound.Next(now))
	require.Equal(t, 15*time.Minute, model.CacheBoundInterval)
}

// The kept pushes are bulky: they are swept every ten minutes, not by the daily pass (B167).
func TestThePushedPacksAreSweptEveryTenMinutes(t *testing.T) {
	t.Parallel()
	swept := func(schedule jobs.Schedule) bool { return schedule.Name == model.PushedPackSweepKind.Name() }
	require.False(t, slices.ContainsFunc(schedules(), swept), "a server without standbys sweeps nothing")
	keeping := controller.Schedules(&controller.ScheduleOptions{HousekeepingAt: jobs.DailyAt(3, 30, time.UTC), FactsAt: jobs.DailyAt(3, 30, time.UTC), KeepsPushes: true})
	index := slices.IndexFunc(keeping, swept)
	require.GreaterOrEqual(t, index, 0)
	sweep := keeping[index]
	now := time.Date(2026, 12, 3, 12, 1, 0, 0, time.UTC)
	require.Equal(t, time.Date(2026, 12, 3, 12, 10, 0, 0, time.UTC), sweep.Next(now))
}
