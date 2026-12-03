package repository_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/secret"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
)

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(postgres.Main(m))
}

const (
	commitHash  = "0123456789abcdef0123456789abcdef01234567"
	imageDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

// checkRecipe is the recipe a run copies.
func checkRecipe() model.Recipe {
	return model.Recipe{Name: "check", Command: []string{"just", "check"}, Timeout: time.Minute, Kind: model.RecipeKindCheck}
}

// queuedRun creates a project and a queued run of it, as an admin key.
func queuedRun(t *testing.T, repositories *testapplication.Repositories) *model.Run {
	t.Helper()
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	project, err := repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)
	run, err := repositories.Runs.Create(ctx, project.Name, func(shared model.Project) (repository.NewRunParameters, error) {
		return repository.NewRunParameters{
			Recipe: shared.Recipes[0], Image: shared.Image, State: model.RunStateQueued, Commit: new(commitHash), RequestedBy: caller.KeyID,
		}, nil
	})
	require.NoError(t, err)
	return run
}

// auditRows counts the audit rows of an operation.
func auditRows(t *testing.T, pool *pgxpool.Pool, operation string) int {
	t.Helper()
	var count int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM livewire_audit WHERE mutation = $1", operation).Scan(&count))
	return count
}

// asAdmin is a context acting as a fresh admin key.
func asAdmin(t *testing.T, keys *repository.KeyRepository) context.Context {
	t.Helper()
	created, err := keys.Create(t.Context(), model.NewAPIKey{Name: "admin", Role: model.RoleAdmin}, secret.Hash(uuid.NewString()))
	require.NoError(t, err)
	return auth.WithIdentity(t.Context(), actor.IdentityOf(*created))
}

func TestNewRepositoriesNeedTheirDependencies(t *testing.T) {
	t.Parallel()
	_, err := repository.NewKeyRepository(nil)
	require.Error(t, err)
	_, err = repository.NewKeyRepository(&repository.KeyRepositoryOptions{})
	require.Error(t, err)
	_, err = repository.NewProjectRepository(&repository.ProjectRepositoryOptions{})
	require.Error(t, err)
	_, err = repository.NewRunRepository(&repository.RunRepositoryOptions{})
	require.Error(t, err)
}

func TestBootstrapAdmin(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	keys, ctx := repositories.Keys, t.Context()

	stored, err := keys.EnsureBootstrapAdmin(ctx, secret.Hash("first"))
	require.NoError(t, err)
	require.True(t, stored)
	stored, err = keys.EnsureBootstrapAdmin(ctx, secret.Hash("second"))
	require.NoError(t, err)
	require.False(t, stored, "an active admin key exists: no second bootstrap key (AUTH-008)")
	admins, err := keys.CountActiveAdmins(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, admins)
	require.Equal(t, 2, auditRows(t, pool, "ensureBootstrapAdmin"), "a write outside the engine audits itself (INT-001)")

	found, err := keys.ActiveByHash(ctx, secret.Hash("first"))
	require.NoError(t, err)
	require.Equal(t, "bootstrap", found.Name)
	_, err = keys.ActiveByHash(ctx, secret.Hash("second"))
	require.ErrorIs(t, err, model.ErrNotFound)
}

func TestRevokeKeepsTheLastAdmin(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	keys := repositories.Keys
	ctx := asAdmin(t, keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)

	_, err = keys.Revoke(ctx, caller.KeyID, model.CheckRevocation)
	require.ErrorIs(t, err, model.ErrConflict)
	member, err := keys.Create(ctx, model.NewAPIKey{Name: "member", Role: model.RoleMember}, secret.Hash("member"))
	require.NoError(t, err)
	require.Equal(t, caller.KeyID, *member.CreatedBy)
	revoked, err := keys.Revoke(ctx, member.ID, model.CheckRevocation)
	require.NoError(t, err)
	require.NotNil(t, revoked.RevokedAt)
	again, err := keys.Revoke(ctx, member.ID, model.CheckRevocation)
	require.NoError(t, err)
	require.Equal(t, revoked.RevokedAt, again.RevokedAt, "revoking a revoked key changes nothing")
	_, err = keys.Revoke(ctx, uuid.New(), model.CheckRevocation)
	require.ErrorIs(t, err, model.ErrNotFound)

	_, err = keys.Create(ctx, model.NewAPIKey{Name: "c\x00i", Role: model.RoleMember}, secret.Hash("nul"))
	require.ErrorIs(t, err, model.ErrInvalid, "SQLSTATE 22021 is invalid input, not a 500")

	listed, err := keys.List(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 2)
}

func TestProjects(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	projects := repositories.Projects
	project := model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}}

	created, err := projects.Create(ctx, project)
	require.NoError(t, err)
	_, err = projects.Create(ctx, project)
	require.ErrorIs(t, err, model.ErrConflict)

	unchanged, err := projects.Update(ctx, "builder", func(current model.Project) (model.Project, error) { return current, nil })
	require.NoError(t, err)
	require.Equal(t, created.UpdatedAt, unchanged.UpdatedAt, "nothing changed, nothing written (INT-003)")
	updated, err := projects.Update(ctx, "builder", func(current model.Project) (model.Project, error) {
		current.Image, current.Recipes = "sandbox:2", nil
		return current, nil
	})
	require.NoError(t, err)
	require.Equal(t, "sandbox:2", updated.Image)
	read, err := projects.ByName(ctx, "builder")
	require.NoError(t, err)
	require.Empty(t, read.Recipes)
	_, err = projects.ByName(ctx, "missing")
	require.ErrorIs(t, err, model.ErrNotFound)
}

func TestRunMovesOutsideTheEngineAreAudited(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := queuedRun(t, repositories)
	require.Equal(t, "builder", run.Project)
	require.Equal(t, checkRecipe(), run.Recipe, "the run copied its recipe (B61)")
	require.Equal(t, "sandbox:1", run.Image)
	require.NotNil(t, run.QueuedAt)

	system := context.Background()
	started, err := repositories.Runs.Move(system, run.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(imageDigest) })
	require.NoError(t, err)
	require.NotNil(t, started.StartedAt)
	require.Equal(t, imageDigest, started.ImageDigest)
	require.Equal(t, 1, auditRows(t, pool, "startRun"))

	_, err = repositories.Runs.Move(system, run.ID, "queueRun", func(current model.Run) (model.Run, error) {
		return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
	})
	require.ErrorIs(t, err, model.ErrConflict)
	require.Equal(t, 0, auditRows(t, pool, "queueRun"), "a refused move writes nothing")

	finished, err := repositories.Runs.Move(system, run.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0), Summary: "ok"})
	})
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Equal(t, 0, *finished.ExitCode)
	require.NotNil(t, finished.FinishedAt)

	_, err = repositories.Runs.Create(system, "missing", func(model.Project) (repository.NewRunParameters, error) {
		t.Fatal("prepare runs only for an existing project")
		return repository.NewRunParameters{}, nil
	})
	require.ErrorIs(t, err, model.ErrNotFound)
	_, err = repositories.Runs.Move(system, uuid.New(), "startRun", func(current model.Run) (model.Run, error) { return current.Started(imageDigest) })
	require.ErrorIs(t, err, model.ErrNotFound)
	hash, err := repositories.Runs.PushTokenHash(system, run.ID)
	require.NoError(t, err)
	require.Nil(t, hash, "a run with its commit waits for no push")
}

func TestCancelRacesStart(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	run := queuedRun(t, repositories)
	moves := map[string]func(current model.Run) (model.Run, error){
		"cancelRun": func(current model.Run) (model.Run, error) { return current.Aborted("cancelled") },
		"startRun":  func(current model.Run) (model.Run, error) { return current.Started(imageDigest) },
	}
	start := make(chan struct{})
	var mutex sync.Mutex
	results := map[string]error{}
	var waitGroup sync.WaitGroup
	for operation, move := range moves {
		waitGroup.Go(func() {
			<-start
			_, err := repositories.Runs.Move(context.Background(), run.ID, operation, move)
			mutex.Lock()
			defer mutex.Unlock()
			results[operation] = err
		})
	}
	close(start)
	waitGroup.Wait()

	require.NoError(t, results["cancelRun"], "a queued or a running run can be cancelled")
	read, err := repositories.Runs.ByID(context.Background(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, read.State)
	require.Empty(t, read.Verdict, "cancelled has no verdict (B62)")
	if results["startRun"] == nil {
		require.NotNil(t, read.StartedAt, "the start won, the cancel came after it")
		require.Equal(t, imageDigest, read.ImageDigest)
	} else {
		require.ErrorIs(t, results["startRun"], model.ErrConflict, "the cancel won: the start writes nothing (B62)")
		require.Nil(t, read.StartedAt)
		require.Empty(t, read.ImageDigest)
	}
	_, err = repositories.Runs.Move(context.Background(), run.ID, "startRun", moves["startRun"])
	require.ErrorIs(t, err, model.ErrConflict, "a terminal state never changes")
}

func TestARunCopiesOneVersionOfItsProject(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)

	// An update of the project in progress: image and recipes changed, not yet committed.
	update, err := pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = update.Rollback(context.Background()) }() // committed below; a failed test rolls back
	_, err = update.Exec(t.Context(), "UPDATE projects SET image = 'sandbox:2' WHERE name = 'builder'")
	require.NoError(t, err)
	_, err = update.Exec(t.Context(), "UPDATE recipes SET timeout_seconds = 3600 WHERE name = 'check'")
	require.NoError(t, err)

	created := make(chan *model.Run, 1)
	go func() {
		run, err := repositories.Runs.Create(context.Background(), "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{Recipe: project.Recipes[0], Image: project.Image, State: model.RunStateQueued, Commit: new(commitHash), RequestedBy: caller.KeyID}, nil
		})
		assert.NoError(t, err)
		created <- run
	}()
	// Create waits for the update's lock and then reads the committed version; a Create that ran
	// only after the commit reads it too, so the order of the two never fails the test. Without
	// FOR SHARE, Create would read the old image at once.
	require.NoError(t, update.Commit(t.Context()))
	run := <-created
	require.NotNil(t, run)
	require.Equal(t, "sandbox:2", run.Image)
	require.Equal(t, time.Hour, run.Recipe.Timeout, "image and recipe of the same version (B61)")
}
