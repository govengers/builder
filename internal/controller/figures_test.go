package controller_test

import (
	"context"
	"testing"

	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// awaitFigures reads pushes of the figures until one satisfies wanted, and answers it.
func awaitFigures(t *testing.T, pushes <-chan client.Push[api.RunFiguresItem], wanted func(api.RunFiguresItem) bool) api.RunFiguresItem {
	t.Helper()
	for pushed := range pushes {
		require.NoError(t, pushed.Err)
		if wanted(pushed.Data) {
			return pushed.Data
		}
	}
	t.Fatal("the figures ended before they showed what the test waited for")
	return api.RunFiguresItem{}
}

func TestTheFiguresMoveLiveWithTheRuns(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := admin.CreateProject(ctx, projectRequest("builder"), nil)
	require.NoError(t, err)

	all, err := admin.SubscribeRunFigures(ctx, apiclient.RunFiguresParameters{})
	require.NoError(t, err)
	first := <-all
	require.NoError(t, first.Err)
	require.Equal(t, "all", first.Data.ID)
	require.Equal(t, "UTC", first.Data.TimeZone)
	require.Equal(t, 4, first.Data.SlotsTotal)
	require.Zero(t, first.Data.Waiting)

	requested, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	awaitFigures(t, all, func(figures api.RunFiguresItem) bool { return figures.Waiting == 1 })
	_, err = admin.CancelRun(ctx, apiclient.CancelRunParameters{ID: requested.ID}, nil)
	require.NoError(t, err)
	cancelled := awaitFigures(t, all, func(figures api.RunFiguresItem) bool { return figures.Waiting == 0 })
	require.Zero(t, cancelled.Green+cancelled.Red+cancelled.Errored, "a cancelled run has no verdict")

	other, err := admin.GetRunFigures(ctx, apiclient.RunFiguresParameters{Project: new("other")})
	require.NoError(t, err)
	require.Equal(t, "other", other.ID)
	require.Zero(t, other.Waiting)
}
