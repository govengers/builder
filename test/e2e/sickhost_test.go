//go:build e2e

package e2e

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// A real agent whose runtime answers a sandbox's creation later than the agent waits for it gives
// the run back: a second agent runs it, and its log is that command's output alone (B176).
func TestARunLeavesAHostThatCannotCreateItsSandbox(t *testing.T) {
	t.Parallel()
	if runtime.GOOS != "linux" {
		t.Skip("NOT TESTED HERE: the agent's sandboxes run the runner, which is Linux only")
	}
	server := startWith(t, launch{database: maintained.Database(t), data: t.TempDir(), until: "startup.lead", without: []string{"EXECUTION"}})
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "echo ok"),
	}}, nil)
	require.NoError(t, err)
	agent := func(name string, environment ...string) {
		key, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: name, Role: api.RoleAgent}, nil)
		require.NoError(t, err)
		startAgent(t, server.serverURL, key.Key, environment...)
	}
	// The run is the sick host's while it is the only one; the healthy one comes while the sick
	// one still waits for its runtime, which it does for 10 s.
	agent("sick", "FAKEENGINE_SLOW_CREATE=1m")
	requested := server.submit(t, admin, "check")
	item := apiclient.RunsItemParameters{ID: requested.ID}
	require.Eventually(t, func() bool {
		run, err := admin.GetRunsItem(t.Context(), item)
		return err == nil && run.State == "running"
	}, 30*time.Second, 20*time.Millisecond)
	agent("healthy")

	follower, err := follow.New(&follow.Options{ServerURL: server.serverURL, APIKey: adminKey})
	require.NoError(t, err)
	followed := &following{seen: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(followed.done)
		followed.end, followed.failure = follower.Follow(t.Context(), requested.ID.String(), 0, followed, follow.Events{})
	}()
	log, ended := followed.ended(t)
	require.Equal(t, "ok\n", log)
	require.Equal(t, "green", ended.Verdict)
	run, err := admin.GetRunsItem(t.Context(), item)
	require.NoError(t, err)
	require.NotNil(t, run.Moved, run.Summary)
	require.Equal(t, "sick", run.Moved.AgentName)
	require.Contains(t, run.Moved.Reason, "the sandbox could not be prepared")
	require.Equal(t, new("healthy"), run.AgentName)
}
