//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// end is the end frame of a run's log stream (design B72).
type end struct {
	Type     string  `json:"type"`
	State    string  `json:"state"`
	Verdict  *string `json:"verdict"`
	ExitCode *int    `json:"exitCode"`
	Offset   int64   `json:"offset"`
}

// follow reads a run's log stream from offset 0 to its end frame, as the CLI does.
func (b *builder) follow(t *testing.T, run string) (string, end) {
	t.Helper()
	address := "ws" + strings.TrimPrefix(b.serverURL, "http") + "/api/v1/runs/" + run + "/log?offset=0"
	connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + adminKey}})
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	defer func() { _ = connection.Close() }()
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(30*time.Second)))
	var log bytes.Buffer
	for {
		kind, data, err := connection.ReadMessage()
		require.NoError(t, err)
		if kind == websocket.BinaryMessage {
			log.Write(data)
			continue
		}
		var frame end
		require.NoError(t, json.Unmarshal(data, &frame))
		return log.String(), frame
	}
}

// submit requests a run of the recipe and pushes a snapshot of a small tree to it, as
// `builder run` does (B11, B64).
func (b *builder) submit(t *testing.T, admin *apiclient.Client, recipe string) *api.RequestedRunItem {
	t.Helper()
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: recipe}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("go.mod", "module example.com/builder\n")
	output, err := caller.Push(b.serverURL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
	require.NoError(t, err, output)
	return requested
}

func recipe(name string, timeoutSeconds int, command ...string) api.Recipe {
	return api.Recipe{Name: name, Command: command, TimeoutSeconds: timeoutSeconds, Kind: api.RecipeKindCheck}
}

func TestARunIsPushedExecutedFollowedAndJudged(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "sh", "-c", `test -f go.mod && echo "run $BUILDER_RUN_ID in $(pwd | xargs basename) with CI=$CI"`),
		recipe("red", 60, "sh", "-c", "echo FAIL; exit 3"),
		recipe("slow", 1, "sleep", "30"),
	}}, nil)
	require.NoError(t, err)

	green := server.submit(t, admin, "green")
	log, frame := server.follow(t, green.ID.String())
	require.Equal(t, "run "+green.ID.String()+" in workspace with CI=true\n", log, "the command ran in the checkout with the server's environment")
	require.Equal(t, end{Type: "end", State: "finished", Verdict: new("green"), ExitCode: new(0), Offset: int64(len(log))}, frame)

	red := server.submit(t, admin, "red")
	log, frame = server.follow(t, red.ID.String())
	require.Equal(t, "FAIL\n", log)
	require.Equal(t, "red", *frame.Verdict)
	require.Equal(t, 3, *frame.ExitCode)

	slow := server.submit(t, admin, "slow")
	_, frame = server.follow(t, slow.ID.String())
	require.Equal(t, "red", *frame.Verdict, "a recipe over its timeout is red")
	timedOut, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: slow.ID})
	require.NoError(t, err)
	require.Equal(t, "timed out after 1 s", timedOut.Summary)
	require.Equal(t, testapplication.DigestOf("example.com/sandbox:1"), *timedOut.ImageDigest)
}

func TestARunningRunIsCancelledAndAMissingImageIsErrored(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("long", 600, "sh", "-c", "echo started; sleep 60"),
	}}, nil)
	require.NoError(t, err)

	long := server.submit(t, admin, "long")
	runs, err := admin.SubscribeRunsItem(t.Context(), apiclient.RunsItemParameters{ID: long.ID})
	require.NoError(t, err)
	for pushed := range runs {
		require.NoError(t, pushed.Err)
		if pushed.Data.State == api.RunStateRunning && pushed.Data.ImageDigest != nil {
			break
		}
	}
	_, err = admin.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: long.ID}, nil)
	require.NoError(t, err)
	log, frame := server.follow(t, long.ID.String())
	require.Equal(t, "started\n", log)
	require.Equal(t, end{Type: "end", State: "cancelled", Offset: int64(len(log))}, frame)

	_, err = admin.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: new("example.com/missing:1")}, nil)
	require.NoError(t, err)
	missing := server.submit(t, admin, "long")
	_, frame = server.follow(t, missing.ID.String())
	require.Equal(t, "errored", *frame.Verdict, "a missing image is the infrastructure's, never red")
}

// A tree over B71's bounds is counted at intake and errored before it is offered (B92): its
// log stream ends at once with the verdict, and its run never reached a sandbox.
// A tree over the bounds or with a submodule passes the remote's hook and is errored at intake,
// never offered to a sandbox (B92).
func TestATreeOverTheBoundsIsErroredAtIntake(t *testing.T) {
	t.Parallel()
	server := start(t, "WORKSPACE_MAXIMUM_FILES=2")
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("green", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	testCases := []struct {
		name    string
		prepare func(caller *testapplication.Checkout)
		summary string
	}{
		{
			name: "too many files",
			prepare: func(caller *testapplication.Checkout) {
				for _, name := range []string{"go.mod", "a.go", "b.go"} {
					caller.Write(name, "x")
				}
				caller.Git("add", "-A")
			},
			summary: "the tree is larger than a workspace may be: 3 files of 3 bytes, at most 2 files of 2147483648 bytes",
		},
		{
			name: "a submodule",
			prepare: func(caller *testapplication.Checkout) {
				caller.Write("go.mod", "x")
				caller.Git("add", "-A")
				caller.Git("update-index", "--add", "--cacheinfo", "160000,"+strings.Repeat("a", 40)+",vendor/module/sub")
			},
			summary: "the tree holds a submodule, which a workspace does not take",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "green"}, nil)
			require.NoError(t, err)
			caller := testapplication.NewCheckout(t)
			testCase.prepare(caller)
			snapshot := caller.Git("commit-tree", "-m", "builder snapshot", caller.Git("write-tree"))
			output, err := caller.Push(server.serverURL+"/git/builder.git", requested.ID.String(), *requested.PushToken, snapshot+":"+requested.RefName)
			require.NoError(t, err, "the hook refuses neither: %s", output)

			log, frame := server.follow(t, requested.ID.String())

			require.Empty(t, log)
			require.Equal(t, "errored", *frame.Verdict)
			refused, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
			require.NoError(t, err)
			require.Equal(t, testCase.summary, refused.Summary)
			require.Nil(t, refused.StartedAt, "never offered to a sandbox")
		})
	}
}
