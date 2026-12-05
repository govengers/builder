package controller_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/google/uuid"

	"github.com/govengers/livewire/livewiretest"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/generated"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The contract gates of livewire on the registry as the server wires it.

func TestGeneratedClientsAreCurrent(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	livewiretest.GeneratedIsCurrentStrict(t, application.Registry, generated.Options("../.."))
	contract, err := controller.Contract()
	require.NoError(t, err)
	livewiretest.GeneratedIsCurrentStrict(t, contract, generated.Options("../..")) // what cmd/generate writes from
}

func bearer(key string) func(request *http.Request) {
	return func(request *http.Request) { request.Header.Set("Authorization", "Bearer "+key) }
}

func gateApplication(application *testapplication.Application) livewiretest.Application {
	return livewiretest.Application{Engine: application.Engine, Handler: application.Handler, SocketPath: server.SocketPath}
}

// seedGates gives every read something to answer: a project and a run; it answers the run.
func seedGates(t *testing.T, admin *apiclient.Client) *api.RequestedRunItem {
	t.Helper()
	_, err := admin.CreateProject(t.Context(), projectRequest("builder"), nil)
	require.NoError(t, err)
	requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	return requested
}

func gateReads(run *api.RequestedRunItem) []livewiretest.Read {
	return []livewiretest.Read{
		{Target: "projects.item", Parameters: map[string]string{"name": "builder"}},
		{Target: "runs.item", Parameters: map[string]string{"id": run.ID.String()}},
	}
}

func TestRESTAndSocketAnswerTheSameBytes(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	run := seedGates(t, application.Client(t, testapplication.AdminKey))
	livewiretest.Parity(t, &livewiretest.ParityOptions{
		Application: gateApplication(application), Authenticate: bearer(testapplication.AdminKey), Reads: gateReads(run),
	})
}

func TestEveryWriteReachesTheSubscriptionsOfItsTables(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	run := seedGates(t, admin)
	full := api.Recipe{Name: "full", Command: []string{"just", "check-all"}, TimeoutSeconds: 3600, Kind: api.RecipeKindFull}
	livewiretest.Stale(t, &livewiretest.StaleOptions{
		Application: gateApplication(application), Authenticate: bearer(testapplication.AdminKey), Reads: gateReads(run),
		Writes: []livewiretest.Write{
			{Table: "projects", Commit: func(ctx context.Context) error {
				_, err := admin.UpdateProject(ctx, apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: new("sandbox:2")}, nil)
				return err
			}},
			{Table: "recipes", Commit: func(ctx context.Context) error {
				_, err := admin.UpdateProject(ctx, apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Recipes: []api.Recipe{full}}, nil)
				return err
			}},
			{Table: "runs", Commit: func(ctx context.Context) error {
				_, err := admin.CancelRun(ctx, apiclient.CancelRunParameters{ID: run.ID}, nil)
				return err
			}},
			{Table: "api_keys", Commit: func(ctx context.Context) error {
				_, err := admin.CreateKey(ctx, api.CreateKeyRequest{Name: "ci", Role: api.Role(model.RoleMember)}, nil)
				return err
			}},
			// An agent's hello writes its row (B82).
			{Table: "agents", Commit: func(context.Context) error {
				_, key := application.IssueAgentKey(t, "agent-"+uuid.NewString())
				application.DialAgent(t, testapplication.AgentDial{Key: key}).Hello(testapplication.NewHello())
				return nil
			}},
			// The figures change when a run does: a request adds a waiting run (B43).
			{Table: service.FiguresTable, Commit: func(ctx context.Context) error {
				_, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "full"}, nil)
				return err
			}},
		},
	})
}
