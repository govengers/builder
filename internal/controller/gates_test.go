package controller_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/livewire/livewiretest"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/generated"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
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
		{Target: "runParts", Parameters: map[string]string{"id": run.ID.String()}},
		{Target: "runUnits", Parameters: map[string]string{"id": run.ID.String()}},
		{Target: "runUnitCounts", Parameters: map[string]string{"id": run.ID.String()}},
		{Target: "projectRoom", Parameters: map[string]string{"name": "builder"}},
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
			// A unit's change reaches the reads of its run, which the trigger's partition names.
			{Table: "run_units", Commit: func(ctx context.Context) error {
				return insertUnit(ctx, application, run.ID)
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
				hello := testapplication.NewHello()
				hello.Projects = model.AgentProjects{"later"} // no project's name until the last write (B158)
				application.DialAgent(t, testapplication.AgentDial{Key: key}).Hello(hello)
				return nil
			}},
			// An agent's room changes with its report and is in no table of the record (B172).
			{Table: service.AgentRoomsTable, Commit: func(ctx context.Context) error {
				_, key := application.IssueAgentKey(t, "agent-"+uuid.NewString())
				agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
				agent.Hello(testapplication.NewHello())
				agent.Send(protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: 2, Occupied: []uuid.UUID{}, NoRoom: true})
				return awaitNoRoom(ctx, admin, "builder")
			}},
			// The rollups change after the facts' batch of a run that ended (B118): a run with a
			// commit the server lacks ends errored at its intake.
			{Table: "run_rollups", Commit: func(ctx context.Context) error {
				project, err := admin.GetProjectsItem(ctx, apiclient.ProjectsItemParameters{Name: "builder"}) // the recipes write may have run
				if err != nil {
					return err
				}
				before, err := admin.GetInsights(ctx, apiclient.InsightsParameters{})
				if err != nil {
					return err
				}
				if _, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: project.Recipes[0].Name, Ref: new(commitHash)}, nil); err != nil {
					return err
				}
				// the write is done once the rollup holds the run: the intake, the verdict, the
				// fact and its rollup happen after the request, and Stale reads after the write
				return awaitRolledUp(ctx, admin, todaysRuns(before)+1)
			}},
			// The figures change when a run does: a request adds a waiting run (B43).
			{Table: service.FiguresTable, Commit: func(ctx context.Context) error {
				_, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "builder", Recipe: "full"}, nil)
				return err
			}},
			// The agents list says which of an agent's projects no project is (B158).
			{Table: "projects", Commit: func(ctx context.Context) error {
				_, err := admin.CreateProject(ctx, projectRequest("later"), nil)
				return err
			}},
		},
	})
}

// insertUnit writes one waiting unit of the run, as the planner does.
func insertUnit(ctx context.Context, application *testapplication.Application, id uuid.UUID) error {
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	if err != nil {
		return err
	}
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	if err != nil {
		return err
	}
	run, err := runs.ByID(ctx, id)
	if err != nil {
		return err
	}
	return units.Insert(ctx, []model.RunUnit{model.NewRunUnit(*run, "example.com/a", "a")})
}

// awaitNoRoom waits, bounded, until no agent has room for the project.
func awaitNoRoom(ctx context.Context, admin *apiclient.Client, project string) error {
	deadline := time.Now().Add(20 * time.Second)
	for {
		room, err := admin.GetProjectRoom(ctx, apiclient.ProjectRoomParameters{Name: project})
		if err != nil || room.NoRoom {
			return err
		}
		if time.Now().After(deadline) {
			return errors.New("the agent's report was not taken")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// todaysRuns is how many runs the rollup of every project holds today.
func todaysRuns(insights *api.InsightsItem) int {
	return insights.Days[len(insights.Days)-1].Runs
}

// awaitRolledUp waits, bounded, until today's rollup of every project holds runs runs.
func awaitRolledUp(ctx context.Context, admin *apiclient.Client, runs int) error {
	deadline := time.Now().Add(20 * time.Second)
	for {
		insights, err := admin.GetInsights(ctx, apiclient.InsightsParameters{})
		if err != nil {
			return err
		}
		if todaysRuns(insights) >= runs {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("today's rollup holds %d runs, not %d", todaysRuns(insights), runs)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
