package service_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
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

// maintained gives the databases a leading test application starts on (testdatabase.Maintained).
var maintained = testdatabase.Maintained(postgres)

func TestMain(m *testing.M) {
	gin.SetMode(gin.ReleaseMode) // the test applications' routers print no route table
	goleak.VerifyTestMain(postgres.Main(m))
}

const (
	commitHash  = "0123456789abcdef0123456789abcdef01234567"
	imageDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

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
	runs, err := service.NewRunService(&service.RunServiceOptions{
		RunRepository: repositories.Runs, Pins: pinsNothing{}, Trees: unusedTrees{}, TreeBounds: testBounds,
	})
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

// pinsNothing are the Pins of services without a git remote: a run's commit is never checked out.
type pinsNothing struct{}

func (pinsNothing) Pin(context.Context, uuid.UUID, uuid.UUID, string) error { return nil }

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
		{Name: "check", Command: []string{"just", "check"}, Timeout: time.Minute, Kind: model.RecipeKindCheck},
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
	_, err = all.runs.Start(system, requested.ID, model.Start{ImageDigest: imageDigest, Tree: commitHash, WorkspaceCommit: commitHash, ExecutionPolicy: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, model.Stages{})
	require.ErrorIs(t, err, model.ErrConflict, "a waiting run waits for its push")
	authenticated, err := all.runs.AuthenticatePush(system, requested.ID, requested.PushToken)
	require.NoError(t, err)
	require.Equal(t, requested.ID, authenticated.ID)
	_, err = all.runs.AuthenticatePush(system, requested.ID, requested.PushToken)
	require.NoError(t, err, "a retried push uses the token again (B66)")
	_, err = all.runs.AuthenticatePush(system, requested.ID, "bldpush_wrong")
	require.ErrorIs(t, err, model.ErrNotFound)
	_, err = all.runs.AuthenticatePush(system, uuid.New(), requested.PushToken)
	require.ErrorIs(t, err, model.ErrNotFound)
	queued, err := all.runs.Queue(system, requested.ID, model.Snapshot{Commit: commitHash, Tree: commitHash}, model.TreeTotals{}, model.Stages{})
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, queued.State)
	again, err := all.runs.Queue(system, requested.ID, model.Snapshot{Commit: commitHash, Tree: commitHash}, model.TreeTotals{}, model.Stages{})
	require.NoError(t, err, "a retried queue of the same snapshot is idempotent (B66)")
	require.Equal(t, queued.QueuedAt, again.QueuedAt, "and writes nothing")
	_, err = all.runs.Queue(system, requested.ID, model.Snapshot{Commit: strings.Repeat("a", 40), Tree: commitHash}, model.TreeTotals{}, model.Stages{})
	require.ErrorIs(t, err, model.ErrConflict, "another snapshot is a conflict")
	_, err = all.runs.AuthenticatePush(system, requested.ID, requested.PushToken)
	require.ErrorIs(t, err, model.ErrConflict, "the token is valid while the run waits")
	running, err := all.runs.Start(system, requested.ID, model.Start{ImageDigest: imageDigest, Tree: commitHash, WorkspaceCommit: commitHash, ExecutionPolicy: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, model.Stages{})
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, running.State)
	finished, err := all.runs.Finish(system, requested.ID, model.Outcome{Verdict: model.VerdictErrored, Summary: model.SummaryLine("image pull failed\nmore")}, model.Stages{})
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

func TestARunKeepsWhatItCopied(t *testing.T) {
	t.Parallel()
	all := newServices(t)
	admin := all.acting(t, model.RoleAdmin)
	check := model.Recipe{Name: "check", Command: []string{"just", "check"}, Timeout: time.Minute, Kind: model.RecipeKindCheck}
	_, err := all.projects.Create(admin, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{check}})
	require.NoError(t, err)
	requested, err := all.runs.Request(admin, model.NewRun{Project: "builder", Recipe: "check", Ref: new(commitHash)})
	require.NoError(t, err)
	require.Empty(t, requested.PushToken, "a run with its commit waits for no push (B69)")
	require.Equal(t, model.RunStateWaiting, requested.State, "it waits for its intake, which counts its tree (B92)")
	_, err = all.runs.Queue(context.Background(), requested.ID, model.Snapshot{Commit: commitHash, Tree: commitHash}, model.TreeTotals{Files: 1}, model.Stages{})
	require.NoError(t, err, "its intake")

	changed := check
	changed.Command, changed.Timeout = []string{"go", "test", "./..."}, time.Hour
	_, err = all.projects.Update(admin, "builder", model.ProjectChange{Image: new("sandbox:2"), Recipes: []model.Recipe{changed}})
	require.NoError(t, err)
	resolved, err := all.projects.ByName(admin, "builder")
	require.NoError(t, err)
	require.Equal(t, "sandbox:2", resolved.Image)

	started, err := all.runs.Start(context.Background(), requested.ID, model.Start{ImageDigest: imageDigest, Tree: commitHash, WorkspaceCommit: commitHash, ExecutionPolicy: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}, model.Stages{})
	require.NoError(t, err)
	require.Equal(t, check, started.Recipe, "a later change of the project does not change the run (B61)")
	require.Equal(t, "sandbox:1", started.Image)
	timedOut, err := all.runs.Finish(context.Background(), requested.ID, model.TimedOut(started.Recipe.Timeout), model.Stages{})
	require.NoError(t, err)
	require.Equal(t, model.VerdictRed, timedOut.Verdict)
	require.Equal(t, "timed out after 60 s", timedOut.Summary)

	waiting, err := all.runs.Request(admin, model.NewRun{Project: "builder", Recipe: "check"})
	require.NoError(t, err)
	aborted, err := all.runs.Abort(context.Background(), waiting.ID, "no push received")
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, aborted.State)
	require.Equal(t, "no push received", aborted.Summary)
	require.Nil(t, aborted.CancelledBy)
}

// testBounds are B71's bounds of the services' tests.
var testBounds = model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1 << 30}

// unusedTrees stands in for the git repositories where a test counts no tree.
type unusedTrees struct{}

func (unusedTrees) TreeOf(context.Context, uuid.UUID, string) (string, error) {
	return "", model.ErrCommitNotFound
}

func (unusedTrees) Walk(context.Context, uuid.UUID, string, model.TreeBounds) (model.TreeTotals, error) {
	return model.TreeTotals{}, model.ErrCommitNotFound
}

func (unusedTrees) ParentTree(context.Context, uuid.UUID, string) (string, error) { return "", nil }

func (unusedTrees) Difference(context.Context, uuid.UUID, string, string, model.TreeBounds) (model.TreeTotals, error) {
	return model.TreeTotals{}, nil
}

func (unusedTrees) Hold(ctx context.Context, _ uuid.UUID, _ model.HoldKind) (context.Context, func(), error) {
	return ctx, func() {}, nil
}

func (unusedTrees) TryHold(ctx context.Context, _ uuid.UUID, _ model.HoldKind) (context.Context, func(), error) {
	return ctx, func() {}, nil
}
