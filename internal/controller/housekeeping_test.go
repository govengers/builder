package controller_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/jobs"
	jobsauth "github.com/govengers/jobs/authadapter"
	"github.com/govengers/jobs/jobstest"
	jobspostgres "github.com/govengers/jobs/postgresadapter"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

func TestTheLogOfAPrunedRunIsRefusedForGood(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")
	endedLongAgo(t, application, requested.ID)
	require.NoError(t, application.Execution.Housekeeping.Pass(t.Context()))

	run, err := application.Client(t, testapplication.AdminKey).GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.NotNil(t, run.FilesPrunedAt, "the API shows the run's files were pruned (B75)")
	stream := dialLog(t, application, requested.ID, 0)
	require.NoError(t, stream.connection.SetReadDeadline(time.Now().Add(10*time.Second)))
	_, _, err = stream.connection.ReadMessage()
	var closed *websocket.CloseError
	require.ErrorAs(t, err, &closed, "no end frame: a client never reads a verdict from a pruned log (B72)")
	require.Equal(t, websocket.ClosePolicyViolation, closed.Code)
	require.Equal(t, "the log was pruned: the run ended longer ago than the retention", closed.Text)
}

func TestAnAdminRequestsAHousekeepingPass(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, member := application.IssueKey(t, "member", model.RoleMember)
	_, err := application.Client(t, member).RunHousekeeping(t.Context(), nil)
	requireRefusal(t, err, http.StatusForbidden)

	admin := application.Client(t, testapplication.AdminKey)
	first, err := admin.RunHousekeeping(t.Context(), nil)
	require.NoError(t, err)
	second, err := admin.RunHousekeeping(t.Context(), nil)
	require.NoError(t, err)
	require.Equal(t, first.JobID, second.JobID, "a pass that waits to start takes the second request")
}

// endedLongAgo moves the end of a run forty days back: longer ago than the retention.
func endedLongAgo(t *testing.T, application *testapplication.Application, run uuid.UUID) {
	t.Helper()
	_, err := application.Pool.Exec(t.Context(), "UPDATE run_files SET ended_at = now() - interval '40 days' WHERE run_id = $1", run)
	require.NoError(t, err)
}

func TestAPassAnAdminRequestedActsAsThatAdmin(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")
	endedLongAgo(t, application, requested.ID)
	_, err = application.Client(t, testapplication.AdminKey).RunHousekeeping(t.Context(), nil)
	require.NoError(t, err)

	store, err := jobspostgres.New(&jobspostgres.Options{Pool: application.Pool, Propagators: []jobs.Propagator{jobsauth.Identity()}})
	require.NoError(t, err)
	filters, err := postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: application.Pool})
	require.NoError(t, err)
	idempotency, err := postgresadapter.NewIdempotencyStore(&postgresadapter.IdempotencyStoreOptions{Pool: application.Pool})
	require.NoError(t, err)
	worker, err := jobs.NewWorker(&jobs.WorkerOptions{
		Store: store, Queues: map[string]jobs.QueueOptions{model.QueueHousekeeping: {Concurrency: 1}},
		Propagators: []jobs.Propagator{jobsauth.Identity()},
	})
	require.NoError(t, err)
	jobController, err := controller.NewJobController(&controller.JobControllerOptions{
		FilterStore: filters, IdempotencyStore: idempotency, AuditStore: application.Audit,
		HousekeepingService: application.Execution.Housekeeping, FactService: application.Facts,
	})
	require.NoError(t, err)
	require.NoError(t, jobController.Register(worker))
	require.Equal(t, 1, jobstest.Drain(t, worker))

	admin, err := application.Keys.Authenticate(t.Context(), testapplication.AdminKey)
	require.NoError(t, err)
	var actor string
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT actor FROM livewire_audit WHERE mutation = 'pruneRunFiles'").Scan(&actor))
	require.Contains(t, actor, admin.ID.String(), "the audit names the admin who asked for the pass (JOB-011, INT-002)")
}

func TestTheLogOfARunBeingPrunedIsHeldOffWithACloseToResumeAfter(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")

	application.Execution.Logs.Prune(requested.ID) // announced: the mark is committing
	stream := dialLog(t, application, requested.ID, 0)
	require.NoError(t, stream.connection.SetReadDeadline(time.Now().Add(10*time.Second)))
	_, _, err = stream.connection.ReadMessage()
	var closed *websocket.CloseError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, websocket.CloseTryAgainLater, closed.Code, "not final while the mark's outcome is open (B75)")
	require.Equal(t, "the log is being pruned; try again", closed.Text)

	application.Execution.Logs.Unprune(requested.ID) // the mark did not commit
	log, frame := dialLog(t, application, requested.ID, 0).readToEnd(t)
	require.Equal(t, "ok\n", log)
	require.Equal(t, "green", *frame.Verdict, "the reader that resumes reads on")
}
