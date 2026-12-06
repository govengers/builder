//go:build e2e

package e2e

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A packed-refs.lock a killed git left in a project's repository would fail the accept of every
// pushed run (its delete of refs/runs/<run id>): the leader's start removes it before it admits a
// push, says so on its event, and the next pushed run is judged (B75).
func TestTheStartRemovesAStalePackedRefsLockBeforeTheFirstAccept(t *testing.T) {
	t.Parallel()
	database, data := postgres.Database(t), t.TempDir()
	first := startWith(t, launch{database: database, data: data, until: "startup.lead"})
	created, err := first.client(t, adminKey).CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "echo ok"),
	}}, nil)
	require.NoError(t, err)
	_, frame := first.follow(t, first.submit(t, first.client(t, adminKey), "check").ID.String())
	require.Equal(t, "green", *frame.Verdict, "the repository exists")
	first.stop(t)
	repository := filepath.Join(data, "git", created.ID.String()+".git")
	require.DirExists(t, repository)
	lock := filepath.Join(repository, "packed-refs.lock")
	require.NoError(t, os.WriteFile(lock, nil, 0o600))

	second := startWith(t, launch{database: database, data: data, until: "startup.lead"})
	// The pass the start requests may collect the repository's objects in a window, which refuses a
	// push meanwhile (503, B117) and which this test's plain push does not wait out as the CLI does.
	second.events.await(t, 2*time.Minute, func(event map[string]any) bool {
		housekeeping, found := event["housekeeping"].(map[string]any)
		return found && housekeeping["result"] != nil
	})
	requested := second.submit(t, second.client(t, adminKey), "check")
	_, frame = second.follow(t, requested.ID.String())
	require.NotNil(t, frame.Verdict, "the run was taken: its accept deleted refs/runs/<run id>")
	require.Equal(t, "green", *frame.Verdict)
	require.NoFileExists(t, lock)
	event := second.events.await(t, 10*time.Second, func(event map[string]any) bool { return event["name"] == "startup.ref_locks" })
	locks := event["git"].(map[string]any)["stale_ref_locks"].([]any)
	require.Len(t, locks, 1)
	require.Equal(t, created.ID.String(), locks[0].(map[string]any)["repository"])
}

// A push whose ref a stale lock keeps out fails, and heals the repository: receive-pack's input
// cannot be read again, so the push is not run again, but its lock failure removes the stale
// locks, the client's next push passes and the run is judged (B75).
func TestAPushThatAStaleLockKeepsOutHealsTheNextPush(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	created, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "echo ok"),
	}}, nil)
	require.NoError(t, err)
	_, frame := server.follow(t, server.submit(t, admin, "check").ID.String())
	require.Equal(t, "green", *frame.Verdict, "the repository exists")

	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	runs := filepath.Join(server.data, "git", created.ID.String()+".git", "refs", "runs")
	require.NoError(t, os.MkdirAll(runs, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(runs, requested.ID.String()+".lock"), nil, 0o600), "a receive-pack killed while it wrote the ref")
	caller := testapplication.NewCheckout(t)
	caller.Write("go.mod", "module example.com/builder\n")
	refspec := caller.Snapshot() + ":" + requested.RefName
	output, err := caller.Push(server.serverURL+"/git/builder.git", requested.ID.String(), *requested.PushToken, refspec)
	require.Error(t, err, "the stale lock keeps the first push out: %s", output)
	server.events.await(t, 10*time.Second, func(event map[string]any) bool {
		recovery, found := event["git"].(map[string]any)
		return found && recovery["ref_lock_recovery"] != nil
	})

	output, err = caller.Push(server.serverURL+"/git/builder.git", requested.ID.String(), *requested.PushToken, refspec)
	require.NoError(t, err, output)
	_, frame = server.follow(t, requested.ID.String())
	require.NotNil(t, frame.Verdict)
	require.Equal(t, "green", *frame.Verdict, "the next push passed")
}
