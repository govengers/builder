package service_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

const commitHash = "0123456789abcdef0123456789abcdef01234567"

// services are the services on a test's own database.
type services struct {
	keys     *service.KeyService
	projects *service.ProjectService
	runs     *service.RunService
}

func newServices(t *testing.T) *services {
	t.Helper()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects})
	require.NoError(t, err)
	runs, err := service.NewRunService(&service.RunServiceOptions{RunRepository: repositories.Runs, ProjectRepository: repositories.Projects})
	require.NoError(t, err)
	return &services{keys: keys, projects: projects, runs: runs}
}

// acting is a context acting as a fresh key of the role.
func (s *services) acting(t *testing.T, role model.Role) context.Context {
	t.Helper()
	issued, err := s.keys.Create(t.Context(), model.NewAPIKey{Name: string(role), Role: role})
	require.NoError(t, err)
	return auth.WithIdentity(t.Context(), actor.IdentityOf(issued.APIKey))
}

func TestNewServicesNeedTheirRepositories(t *testing.T) {
	t.Parallel()
	_, err := service.NewKeyService(nil)
	require.Error(t, err)
	_, err = service.NewProjectService(&service.ProjectServiceOptions{})
	require.Error(t, err)
	_, err = service.NewRunService(&service.RunServiceOptions{})
	require.Error(t, err)
}

func TestEnsureBootstrapAdmin(t *testing.T) {
	t.Parallel()
	keys := newServices(t).keys
	ctx := t.Context()
	require.ErrorIs(t, keys.EnsureBootstrapAdmin(ctx, ""), service.ErrNoAdminKey)
	require.ErrorIs(t, keys.EnsureBootstrapAdmin(ctx, "short"), model.ErrInvalid)
	require.ErrorIs(t, keys.EnsureBootstrapAdmin(ctx, " "+testapplication.AdminKey), model.ErrInvalid)
	require.NoError(t, keys.EnsureBootstrapAdmin(ctx, testapplication.AdminKey))
	require.NoError(t, keys.EnsureBootstrapAdmin(ctx, ""), "a later start needs no key")

	found, err := keys.Authenticate(ctx, testapplication.AdminKey)
	require.NoError(t, err)
	require.Equal(t, model.RoleAdmin, found.Role)
	_, err = keys.Authenticate(ctx, "bld_unknown")
	require.ErrorIs(t, err, model.ErrNotFound)
	_, err = keys.Create(ctx, model.NewAPIKey{Name: "x"})
	require.ErrorIs(t, err, model.ErrInvalid)
}

func TestRunLifecycle(t *testing.T) {
	t.Parallel()
	all := newServices(t)
	admin := all.acting(t, model.RoleAdmin)
	member := all.acting(t, model.RoleMember)
	_, err := all.projects.Create(admin, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{
		{Name: "check", Command: []string{"just", "check"}, Timeout: 60e9, Kind: model.RecipeKindCheck},
	}})
	require.NoError(t, err)
	_, err = all.projects.Create(admin, model.NewProject{Name: "Builder"})
	require.ErrorIs(t, err, model.ErrInvalid)

	_, err = all.runs.Request(t.Context(), model.NewRun{Project: "builder", Recipe: "check"})
	require.ErrorIs(t, err, auth.ErrUnauthenticated)
	_, err = all.runs.Request(member, model.NewRun{Project: "missing", Recipe: "check"})
	require.ErrorIs(t, err, model.ErrInvalid)
	_, err = all.runs.Request(member, model.NewRun{Project: "builder"})
	require.ErrorIs(t, err, model.ErrInvalid)

	requested, err := all.runs.Request(member, model.NewRun{Project: "builder", Recipe: "check"})
	require.NoError(t, err)
	require.NotEmpty(t, requested.PushToken)
	system := context.Background()
	_, err = all.runs.Start(system, requested.ID)
	require.ErrorIs(t, err, model.ErrConflict, "a waiting run waits for its push")
	queued, err := all.runs.Queue(system, requested.ID, model.Snapshot{Commit: commitHash, Tree: commitHash})
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
	running, err := all.runs.Start(system, requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, running.State)
	finished, err := all.runs.Finish(system, requested.ID, model.Outcome{Verdict: model.VerdictErrored, Summary: model.SummaryLine("image pull failed\nmore")})
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, finished.Verdict)
	require.Nil(t, finished.ExitCode)
	require.Equal(t, "image pull failed", finished.Summary)
	_, err = all.runs.Cancel(member, requested.ID)
	require.ErrorIs(t, err, model.ErrConflict)
	_, err = all.runs.Cancel(t.Context(), requested.ID)
	require.ErrorIs(t, err, auth.ErrUnauthenticated)
	_, err = all.runs.Cancel(member, uuid.New())
	require.ErrorIs(t, err, model.ErrNotFound)
}
