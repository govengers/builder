package controller_test

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"slices"
	"testing"

	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/apiclient"
)

// Every entry of the list of statements that may run without a bound is one a caller's wait still
// comes by: an entry nothing uses any more is taken off the list.
func TestEveryExemptionFromTheBoundsIsUsed(t *testing.T) {
	t.Parallel()
	// an agent's run: its transfers and its fetch come by the agents' routes
	held := assignedToAnAgent(t)
	files := agentFiles(t, held.application, held.key)
	path, hash := writtenFile(t, "content")
	_, err := files.Put(t.Context(), held.assign.Assignment, "file", path, false)
	require.NoError(t, err)
	require.NoError(t, files.Get(t.Context(), held.assign.Assignment, hash, filepath.Join(t.TempDir(), "got"), false))
	for _, upload := range []bool{false, true} { // whatever it is answered, the agent is looked up first
		requestObjects(t, held.application, objectsRequest{key: held.key, project: held.assign.Project.String(), upload: upload})
	}
	application := testapplication.New(t, postgres)
	application.Execution.Sandboxes.SetScript(testapplication.Exits("PASS\n", 0))
	newProject(t, application, "builder")
	_, err = application.Client(t, testapplication.AdminKey).GetProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: "builder"})
	require.NoError(t, err)
	declared, err := json.Marshal(projectRequest("batched"))
	require.NoError(t, err)
	_, err = application.Client(t, testapplication.AdminKey).Batch(t.Context(), []livewire.BatchCall{{Target: "createProject", Body: declared}}, nil)
	require.NoError(t, err)
	requested := requestRun(t, application, "builder")
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	output, err := caller.Push(remoteOf(application, "builder"), requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	awaitVerdict(t, application, requested.ID, "green")
	for _, log := range []string{"/build-log", "/unit-log?unit=example.com/none"} {
		request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, application.Server.URL+controller.BasePath+"/runs/"+requested.ID.String()+log, nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+testapplication.AdminKey)
		response, err := http.DefaultClient.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
	}
	_, key := application.IssueAgentKey(t, "agent-1")
	application.DialAgent(t, testapplication.AgentDial{Key: key}).Hello(testapplication.NewHello())

	pushes, err := application.Client(t, testapplication.AdminKey).SubscribeRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	testapplication.Receive(t, pushes, testapplication.AwaitDeadline, "the run's snapshot")

	elsewhere := held.application.UnusedExemptions() // each application saw its own share
	require.Empty(t, slices.DeleteFunc(application.UnusedExemptions(), func(entry string) bool { return !slices.Contains(elsewhere, entry) }))
}
