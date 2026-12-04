//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

func requireStatus(t *testing.T, err error, status int) {
	t.Helper()
	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, status, refusal.Status, refusal.Error())
}

func TestTheBootstrapKeyIsTheFirstAdmin(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	keys, err := admin.GetKeys(t.Context())
	require.NoError(t, err)
	require.Len(t, keys.Items, 1)
	require.Equal(t, api.RoleAdmin, keys.Items[0].Role)

	_, err = server.client(t, "bld_not-a-key").GetRuns(t.Context(), apiclient.RunsListQuery{})
	requireStatus(t, err, http.StatusUnauthorized)
	_, err = admin.RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keys.Items[0].ID}, nil)
	requireStatus(t, err, http.StatusConflict)
}

func TestAMemberRequestsFollowsAndCancelsARun(t *testing.T) {
	t.Parallel()
	server := start(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	admin := server.client(t, adminKey)
	issued, err := admin.CreateKey(ctx, api.CreateKeyRequest{Name: "ci", Role: api.RoleMember}, nil)
	require.NoError(t, err)
	member := server.client(t, issued.Key)

	_, err = member.CreateProject(ctx, api.CreateProjectRequest{Name: "builder", Image: "sandbox:1"}, nil)
	requireStatus(t, err, http.StatusForbidden)
	project, err := admin.CreateProject(ctx, api.CreateProjectRequest{
		Name: "builder", Image: "ghcr.io/example/sandbox:1", OriginURL: new("https://example.com/builder.git"), DefaultBranch: new("main"),
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.Equal(t, "builder", project.Name)

	requested, err := member.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateWaiting, requested.Run.State)
	require.Equal(t, "refs/runs/"+requested.ID.String(), requested.RefName)
	require.NotNil(t, requested.PushToken)

	pushes, err := member.SubscribeRunsItem(ctx, apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	snapshot := <-pushes
	require.NoError(t, snapshot.Err)
	require.Equal(t, api.RunStateWaiting, snapshot.Data.State)

	cancelled, err := member.CancelRun(ctx, apiclient.CancelRunParameters{ID: requested.ID}, nil)
	require.NoError(t, err)
	require.Equal(t, api.RunStateCancelled, cancelled.State)
	pushed := <-pushes
	require.NoError(t, pushed.Err)
	require.Equal(t, livewire.PushReplace, pushed.Kind)
	require.Equal(t, api.RunStateCancelled, pushed.Data.State, "the socket saw the cancel")
	require.NotNil(t, pushed.Data.CancelledAt)

	runs, err := member.GetRuns(ctx, apiclient.RunsListQuery{})
	require.NoError(t, err)
	require.Equal(t, 1, runs.Total)
}
