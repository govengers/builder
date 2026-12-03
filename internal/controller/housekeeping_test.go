package controller_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// later is a clock forty days ahead: every run of the test ended longer ago than the retention.
func later() time.Time { return time.Now().Add(40 * 24 * time.Hour) }

func TestTheLogOfAPrunedRunIsRefusedForGood(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{HousekeepingNow: later})
	newProject(t, application, "builder")
	requested := requestRun(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")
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
