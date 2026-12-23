package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The CLI's watch of a run (B113) against the server's own live read: the run as it is, again
// after each change, closed with its context, and closed for a run that is not there.
func TestTheCLIsClientWatchesARunOfTheServer(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "watched", Image: "sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "watched", Recipe: "check"}, nil)
	require.NoError(t, err)
	watcher, err := cli.NewAPIClient(&cli.APIClientOptions{
		ServerURL: application.Server.URL, APIKey: testapplication.AdminKey, Transport: application.Server.Client().Transport,
	})
	require.NoError(t, err)
	id := requested.Run.ID.String()

	runs, err := watcher.WatchRun(t.Context(), id)
	require.NoError(t, err)
	first := testapplication.Receive(t, runs, testapplication.AwaitDeadline, "the run as it is")
	require.Equal(t, id, first.ID)
	require.Equal(t, cli.RunStateWaiting, first.State)
	require.Equal(t, "push", first.WaitingFor)

	_, err = watcher.CancelRun(t.Context(), id)
	require.NoError(t, err)
	changed := testapplication.Receive(t, runs, testapplication.AwaitDeadline, "the change")
	require.Equal(t, cli.RunStateCancelled, changed.State)
	require.Empty(t, changed.WaitingFor)

	ctx, stop := context.WithCancel(t.Context())
	stopped, err := watcher.WatchRun(ctx, id)
	require.NoError(t, err)
	testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "the run as it is")
	stop()
	closed(t, stopped, "the watch ends with its context")

	missing, err := watcher.WatchRun(t.Context(), uuid.NewString())
	require.NoError(t, err)
	closed(t, missing, "no run is there to be watched")
}

func closed(t *testing.T, runs <-chan cli.Run, why string) {
	t.Helper()
	select {
	case run, open := <-runs:
		require.False(t, open, "%s: %+v", why, run)
	case <-time.After(testapplication.AwaitDeadline):
		t.Fatalf("%s: still open after %s", why, testapplication.AwaitDeadline)
	}
}
