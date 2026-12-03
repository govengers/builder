//go:build e2e

package e2e

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

func TestHousekeepingPassesAfterTheStartAndOnAnAdminsRequest(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "echo ok"),
	}}, nil)
	require.NoError(t, err)
	requested := server.submit(t, admin, "check")
	_, frame := server.follow(t, requested.ID.String())
	require.Equal(t, "green", *frame.Verdict)

	pass := server.events.await(t, 30*time.Second, func(event map[string]any) bool {
		housekeeping, found := event["housekeeping"].(map[string]any)
		return found && housekeeping["result"] != nil
	})
	require.Equal(t, "completed", pass["housekeeping"].(map[string]any)["result"], "the pass requested at the start ran once the reconciliation was done (B75)")
	run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.Nil(t, run.FilesPrunedAt, "a run within the retention keeps its files")

	exit, stdout, stderr := server.cli(t, t.TempDir(), "api", "run-housekeeping")
	require.Equal(t, 0, exit, stderr)
	var requestedPass api.HousekeepingItem
	require.NoError(t, json.Unmarshal([]byte(stdout), &requestedPass))
	require.NotZero(t, requestedPass.JobID, "an admin's request is a job of the housekeeping queue")
}
