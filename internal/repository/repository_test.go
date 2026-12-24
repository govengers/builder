package repository_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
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

// policy is the fingerprint of an execution policy.
const policy = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// startOf is a start of the run with a ref at commitHash, whose tree is commitHash too.
func startOf(model.Run) model.Start {
	return model.Start{ImageDigest: imageDigest, Tree: commitHash, WorkspaceCommit: commitHash, ExecutionPolicy: policy}
}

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
	repositories, pool := testapplication.NewRepositories(t, postgres)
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

	require.Equal(t, 2, auditRows(t, pool, "createKey"), "a key created outside the engine is audited (INT-001)")
	require.Equal(t, 1, auditRows(t, pool, "revokeKey"), "a repeated revocation writes no second row")

	listed, err := keys.List(ctx)
	require.NoError(t, err)
	require.Len(t, listed, 2)
}

func TestProjects(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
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
	require.Equal(t, 1, auditRows(t, pool, "updateProject"), "the no-op update wrote nothing (INT-003)")
	var changes string
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT parameters->'changes' FROM livewire_audit WHERE mutation = 'projectChanged'").Scan(&changes))
	require.JSONEq(t, `[
		{"field": "image", "before": "sandbox:1", "after": "sandbox:2"},
		{"field": "recipes", "before": [{"name": "check", "command": ["just", "check"], "timeoutSeconds": 60, "kind": "check"}], "after": []}
	]`, changes, "every changed field before and after (INT-002)")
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
	started, err := repositories.Runs.Move(system, run.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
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
	_, err = repositories.Runs.Move(system, uuid.New(), "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.ErrorIs(t, err, model.ErrNotFound)
	hash, err := repositories.Runs.PushTokenHash(system, run.ID)
	require.NoError(t, err)
	require.Nil(t, hash, "a run with its commit waits for no push")
}

// blockedOnce is a move that, the first time it is asked, signals that it decided on the state it
// read and waits until released before its guarded statement runs: the race of B62, fixed in one
// order.
func blockedOnce(move func(current model.Run) (model.Run, error), decided chan<- struct{}, release <-chan struct{}) func(current model.Run) (model.Run, error) {
	var once sync.Once
	return func(current model.Run) (model.Run, error) {
		once.Do(func() {
			close(decided)
			<-release
		})
		return move(current)
	}
}

// race runs loser's move up to its decision, then winner's move to its commit, then lets the loser
// write; it answers the loser's error.
func race(t *testing.T, runs *repository.RunRepository, id uuid.UUID, winner, loser func(current model.Run) (model.Run, error)) error {
	t.Helper()
	decided, release, lost := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		_, err := runs.Move(context.Background(), id, "loser", blockedOnce(loser, decided, release))
		lost <- err
	}()
	<-decided
	_, err := runs.Move(context.Background(), id, "winner", winner)
	require.NoError(t, err)
	close(release)
	return <-lost
}

func TestCancelRacesStart(t *testing.T) {
	t.Parallel()
	cancel := func(current model.Run) (model.Run, error) { return current.Aborted("cancelled") }
	start := func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) }

	t.Run("the start commits first", func(t *testing.T) {
		t.Parallel()
		repositories, _ := testapplication.NewRepositories(t, postgres)
		run := queuedRun(t, repositories)
		err := race(t, repositories.Runs, run.ID, start, cancel)
		require.ErrorIs(t, err, model.ErrConflict, "the cancel decided on queued and loses cleanly (B62)")
		read, err := repositories.Runs.ByID(context.Background(), run.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateRunning, read.State)
		require.Equal(t, imageDigest, read.ImageDigest)
		require.Nil(t, read.CancelledAt)
	})
	t.Run("the cancel commits first", func(t *testing.T) {
		t.Parallel()
		repositories, _ := testapplication.NewRepositories(t, postgres)
		run := queuedRun(t, repositories)
		err := race(t, repositories.Runs, run.ID, cancel, start)
		require.ErrorIs(t, err, model.ErrConflict, "the launch finds its run cancelled (B62)")
		read, err := repositories.Runs.ByID(context.Background(), run.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateCancelled, read.State)
		require.Empty(t, read.Verdict, "cancelled has no verdict")
		require.Nil(t, read.StartedAt)
		require.Empty(t, read.ImageDigest)
		_, err = repositories.Runs.Move(context.Background(), run.ID, "startRun", start)
		require.ErrorIs(t, err, model.ErrConflict, "a terminal state never changes")
	})
	t.Run("two queues of the same snapshot", func(t *testing.T) {
		t.Parallel()
		repositories, _ := testapplication.NewRepositories(t, postgres)
		ctx := asAdmin(t, repositories.Keys)
		caller, err := actor.Caller(ctx)
		require.NoError(t, err)
		_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
		require.NoError(t, err)
		waiting, err := repositories.Runs.Create(ctx, "builder", func(project model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{Recipe: project.Recipes[0], Image: project.Image, State: model.RunStateWaiting, PushTokenHash: secret.Hash("token"), RequestedBy: caller.KeyID}, nil
		})
		require.NoError(t, err)
		queue := func(current model.Run) (model.Run, error) {
			return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
		}
		require.NoError(t, race(t, repositories.Runs, waiting.ID, queue, queue), "a retried queue that lost the race is idempotent (B66)")
	})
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

// The open runs are read to the end, a page at a time, oldest first (B66).
func TestEveryOpenRunIsReadPastOnePage(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	first := queuedRun(t, repositories)
	// 600 more queued runs, written at once; their ids keep their order
	_, err := pool.Exec(t.Context(), `
		INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at)
		SELECT project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at
		FROM runs, generate_series(1, 600) WHERE id = $1`, first.ID)
	require.NoError(t, err)
	open, err := repositories.Runs.InStates(t.Context(), model.RunStateQueued)
	require.NoError(t, err)
	require.Len(t, open, 601)
	require.Equal(t, first.ID, open[0].ID)
	require.True(t, slices.IsSortedFunc(open, func(left, right model.Run) int {
		if order := left.CreatedAt.Compare(right.CreatedAt); order != 0 {
			return order
		}
		return strings.Compare(left.ID.String(), right.ID.String())
	}))
}

// Each page of the open runs gets the bound, not the whole list: a list whose pages together take
// longer than the bound is still read (B71). Every page's statement carries a deadline of its own,
// set when the page starts; the test reads the deadlines, not the wall clock, so no load decides it.
func TestEachPageOfTheOpenRunsIsBoundedOnItsOwn(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	first := queuedRun(t, repositories)
	_, err := pool.Exec(t.Context(), `
		INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at)
		SELECT project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at
		FROM runs, generate_series(1, 2000) WHERE id = $1`, first.ID)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), `UPDATE runs SET state = 'running', started_at = now(), agent_id = $2, agent_session = gen_random_uuid(),
		assignment_fence = 1 WHERE id = $1`, first.ID, agentKey(t, repositories)) // the oldest, so on the first page
	require.NoError(t, err)
	runs, deadlines := tellingDeadlines(t, pool)

	started := time.Now()
	open, err := runs.InStatesEachPageWithin(t.Context(), withinPage, model.RunStateQueued, model.RunStateRunning)
	require.NoError(t, err)
	require.Len(t, open, 2001) // 500 a page
	told := deadlines()
	require.Len(t, told, 6, "one statement a page, and the first page's assignments")
	require.Equal(t, told[0], told[1], "a page's assignments lie in its bound")
	requireBoundedEach(t, started, told[1:])
}

// Each page of the kept pushes gets the bound too, as those of the open runs do.
func TestEachPageOfTheKeptPushesIsBoundedOnItsOwn(t *testing.T) {
	t.Parallel()
	_, pool := testapplication.NewRepositories(t, postgres)
	_, err := pool.Exec(t.Context(), `
		INSERT INTO pushed_packs (run_id, project_id, receive_id, tip, tree, parent, chunks, bytes, sha256)
		SELECT gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), '', '', '', 1, 1, decode(repeat('00', 32), 'hex')
		FROM generate_series(1, 1001)`)
	require.NoError(t, err)
	runs, deadlines := tellingDeadlines(t, pool)

	started := time.Now()
	kept, err := runs.KeptPushes(t.Context(), withinPage)
	require.NoError(t, err)
	require.Len(t, kept, 1001) // 500 a page
	told := deadlines()
	require.Len(t, told, 3, "one statement a page")
	requireBoundedEach(t, started, told)
}

const perPage = time.Hour

func withinPage(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, perPage)
}

// tellingDeadlines are the runs of the pool's database, and what answers the deadline each of their
// statements ran under.
func tellingDeadlines(t *testing.T, pool *pgxpool.Pool) (runs *repository.RunRepository, told func() []time.Time) {
	t.Helper()
	var mutex sync.Mutex
	var deadlines []time.Time
	configuration := pool.Config().Copy()
	configuration.PrepareConn = func(ctx context.Context, _ *pgx.Conn) (bool, error) {
		deadline, _ := ctx.Deadline()
		mutex.Lock()
		defer mutex.Unlock()
		deadlines = append(deadlines, deadline)
		return true, nil
	}
	bounded, err := pgxpool.NewWithConfig(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(bounded.Close)
	audit, err := postgresadapter.NewAuditStore(&postgresadapter.AuditStoreOptions{Pool: bounded})
	require.NoError(t, err)
	runs, err = repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: bounded, Auditor: audit})
	require.NoError(t, err)
	return runs, func() []time.Time {
		mutex.Lock()
		defer mutex.Unlock()
		return slices.Clone(deadlines)
	}
}

// requireBoundedEach requires the pages of a read that began at started and has ended to have had
// perPage each, from their own start.
func requireBoundedEach(t *testing.T, started time.Time, deadlines []time.Time) {
	t.Helper()
	ended := time.Now()
	for page, deadline := range deadlines {
		require.False(t, deadline.Before(started.Add(perPage)), "page %d is bounded by the bound from its start", page)
		require.False(t, deadline.After(ended.Add(perPage)), "page %d is bounded by the bound from its start", page)
		if page > 0 {
			require.True(t, deadline.After(deadlines[page-1]), "page %d gets a bound of its own, not the list's", page)
		}
	}
}

func TestTheNewestJudgedRunIsReadForTheWholeKey(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	system := context.Background()
	source := queuedRun(t, repositories)
	_, err := repositories.Runs.Move(system, source.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	finished, err := repositories.Runs.Move(system, source.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	})
	require.NoError(t, err)
	require.Equal(t, commitHash, finished.Tree, "a run with a ref records the tree it checked out")
	recipe := checkRecipe()
	key := model.AnswerKey{Project: source.ProjectID, Tree: commitHash, WorkspaceCommit: commitHash, ImageDigest: imageDigest, ExecutionPolicy: policy, Command: recipe.Command, Kind: recipe.Kind, Timeout: recipe.Timeout}
	const before = time.Hour // the age a source may have

	found, err := repositories.Runs.NewestJudgedRun(system, key, before)
	require.NoError(t, err)
	require.Equal(t, source.ID, found.ID)

	misses := map[string]func(key *model.AnswerKey){
		"project": func(key *model.AnswerKey) { key.Project = uuid.New() },
		"tree":    func(key *model.AnswerKey) { key.Tree = strings.Repeat("e", 40) },
		"digest":  func(key *model.AnswerKey) { key.ImageDigest = "sha256:" + strings.Repeat("f", 64) },
		"command": func(key *model.AnswerKey) { key.Command = []string{"just", "check", "-v"} },
		// a units declaration beside the same command is another key (B130)
		"units": func(key *model.AnswerKey) {
			key.Units = (model.Units{Kind: model.UnitKindGo, Packages: []string{"./..."}}).Canonical()
		},
		"kind":    func(key *model.AnswerKey) { key.Kind = model.RecipeKindFull },
		"timeout": func(key *model.AnswerKey) { key.Timeout = 2 * time.Minute },
		"commit":  func(key *model.AnswerKey) { key.WorkspaceCommit = strings.Repeat("d", 40) },
		"policy":  func(key *model.AnswerKey) { key.ExecutionPolicy = "sha256:" + strings.Repeat("b", 64) },
	}
	for name, change := range misses {
		changed := key
		change(&changed)
		_, err := repositories.Runs.NewestJudgedRun(system, changed, before)
		require.ErrorIs(t, err, model.ErrNotFound, name)
	}
	_, err = repositories.Runs.NewestJudgedRun(system, key, time.Nanosecond)
	require.ErrorIs(t, err, model.ErrNotFound, "too old")
	// a later errored run is the infrastructure's and does not count; a later red one does (B74)
	errored := anotherRun(t, repositories, model.Outcome{Verdict: model.VerdictErrored, Summary: "the sandbox was lost"})
	found, err = repositories.Runs.NewestJudgedRun(system, key, before)
	require.NoError(t, err)
	require.Equal(t, source.ID, found.ID, "not the errored run %s", errored)
	red := anotherRun(t, repositories, model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"})
	found, err = repositories.Runs.NewestJudgedRun(system, key, before)
	require.NoError(t, err)
	require.Equal(t, red, found.ID)
	require.Equal(t, model.VerdictRed, found.Verdict)
}

// anotherRun executes one more run of queuedRun's project and commit, with outcome.
func anotherRun(t *testing.T, repositories *testapplication.Repositories, outcome model.Outcome) uuid.UUID {
	t.Helper()
	run := anotherQueuedRun(t, repositories)
	system := context.Background()
	_, err := repositories.Runs.Move(system, run, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	_, err = repositories.Runs.Move(system, run, "finishRun", func(current model.Run) (model.Run, error) { return current.Finished(outcome) })
	require.NoError(t, err)
	return run
}

func TestTheAnswerMoveRechecksItsSourceByTheDatabasesClock(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	system := context.Background()
	source := queuedRun(t, repositories)
	_, err := repositories.Runs.Move(system, source.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	green, err := repositories.Runs.Move(system, source.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	})
	require.NoError(t, err)
	recipe := checkRecipe()
	key := model.AnswerKey{
		Project: source.ProjectID, Tree: commitHash, WorkspaceCommit: commitHash, ImageDigest: imageDigest, ExecutionPolicy: policy,
		Command: recipe.Command, Kind: recipe.Kind, Timeout: recipe.Timeout,
	}
	answer := func(maximumAge time.Duration) (*model.Run, error) {
		queued := anotherQueuedRun(t, repositories)
		return repositories.Runs.Answer(system, queued, key, maximumAge, func(current model.Run) (model.Run, error) {
			return current.Answered(*green, key, time.Now())
		})
	}

	answered, err := answer(time.Hour)
	require.NoError(t, err)
	require.Equal(t, &green.ID, answered.AnsweredFrom)
	require.Equal(t, model.VerdictGreen, answered.Verdict)

	_, err = answer(time.Nanosecond)
	require.ErrorIs(t, err, model.ErrConflict, "the source grew too old by the database's clock")

	anotherRun(t, repositories, model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"})
	_, err = answer(time.Hour)
	require.ErrorIs(t, err, model.ErrConflict, "a red finished after the lookup: the source no longer answers")
}

// An answered run holds its source's files or is not answered (B140): a row of its own under one
// of their names, with other bytes, is not replaced, so the answer is refused.
func TestAnAnswerIsRefusedWhereTheRunHoldsOtherFilesThanItsSource(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	system := context.Background()
	source := queuedRun(t, repositories)
	_, err := repositories.Runs.Move(system, source.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	held := func(run uuid.UUID, hash string) {
		_, err := pool.Exec(system, "INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'out', $2, 7, false, false)", run, strings.Repeat(hash, 64))
		require.NoError(t, err)
	}
	// only a part's run has files: the source is made one of another run
	_, err = pool.Exec(system, `UPDATE runs SET parent_run = $2, part = 'a', part_files = '{"outputs":["out"]}' WHERE id = $1`, source.ID, anotherQueuedRun(t, repositories))
	require.NoError(t, err)
	held(source.ID, "a")
	green, err := repositories.Runs.Move(system, source.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	})
	require.NoError(t, err)
	recipe := checkRecipe()
	key := model.AnswerKey{
		Project: source.ProjectID, Tree: commitHash, WorkspaceCommit: commitHash, ImageDigest: imageDigest, ExecutionPolicy: policy,
		Command: recipe.Command, Kind: recipe.Kind, Timeout: recipe.Timeout,
	}
	queued := anotherQueuedRun(t, repositories)
	held(queued, "b")

	_, err = repositories.Runs.Answer(system, queued, key, time.Hour, func(current model.Run) (model.Run, error) {
		return current.Answered(*green, key, time.Now())
	})

	require.ErrorIs(t, err, model.ErrConflict)
	require.ErrorContains(t, err, "holds other files than its source")
}

// anotherQueuedRun requests one more run of queuedRun's project and commit.
func anotherQueuedRun(t *testing.T, repositories *testapplication.Repositories) uuid.UUID {
	t.Helper()
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	run, err := repositories.Runs.Create(ctx, "builder", func(shared model.Project) (repository.NewRunParameters, error) {
		return repository.NewRunParameters{
			Recipe: shared.Recipes[0], Image: shared.Image, State: model.RunStateQueued, Commit: new(commitHash), RequestedBy: caller.KeyID,
		}, nil
	})
	require.NoError(t, err)
	return run.ID
}

// A cancel that holds the run's row and rolls back after the source expired: the answer waits for
// the row before it checks the age, so it no longer goes through (B74).
func TestAnAnswerChecksTheAgeAfterTheRowIsItsOwn(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	system := context.Background()
	source := queuedRun(t, repositories)
	_, err := repositories.Runs.Move(system, source.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	green, err := repositories.Runs.Move(system, source.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	})
	require.NoError(t, err)
	recipe := checkRecipe()
	key := model.AnswerKey{
		Project: source.ProjectID, Tree: commitHash, WorkspaceCommit: commitHash, ImageDigest: imageDigest, ExecutionPolicy: policy,
		Command: recipe.Command, Kind: recipe.Kind, Timeout: recipe.Timeout,
	}
	queued := anotherQueuedRun(t, repositories)
	holding, err := pool.Begin(t.Context())
	require.NoError(t, err)
	_, err = holding.Exec(t.Context(), "UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1", queued)
	require.NoError(t, err, "a cancel holds the row")

	answered := make(chan error, 1)
	go func() {
		// the source is younger than this when the answer begins, older when the cancel ends
		_, err := repositories.Runs.Answer(system, queued, key, time.Since(*green.FinishedAt)+500*time.Millisecond, func(current model.Run) (model.Run, error) {
			return current.Answered(*green, key, time.Now())
		})
		answered <- err
	}()
	time.Sleep(time.Second) // the cancel holds the row past the source's age: a deadline of the test, the server polls nothing
	require.NoError(t, holding.Rollback(t.Context()))
	require.ErrorIs(t, <-answered, model.ErrConflict, "the evidence expired while the answer waited for the row")
	run, err := repositories.Runs.ByID(system, queued)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, run.State)
}

// "Newest" is the order in which executed runs of a key were judged under its lock, never a clock
// (B74): a red judged after a green is the newest even when the database's clock stepped back
// between them.
func TestTheNewestVerdictIsTheLastJudgedWhateverTheClock(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	system := context.Background()
	first := queuedRun(t, repositories)
	_, err := repositories.Runs.Move(system, first.ID, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
	require.NoError(t, err)
	green, err := repositories.Runs.Move(system, first.ID, "finishRun", func(current model.Run) (model.Run, error) {
		return current.Finished(model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	})
	require.NoError(t, err)
	red := anotherRun(t, repositories, model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"})
	_, err = pool.Exec(t.Context(), "UPDATE runs SET finished_at = $2 WHERE id = $1", red, green.FinishedAt.Add(-time.Minute))
	require.NoError(t, err, "the clock stepped back between the two finishes")
	recipe := checkRecipe()
	key := model.AnswerKey{
		Project: first.ProjectID, Tree: commitHash, WorkspaceCommit: commitHash, ImageDigest: imageDigest, ExecutionPolicy: policy,
		Command: recipe.Command, Kind: recipe.Kind, Timeout: recipe.Timeout,
	}

	newest, err := repositories.Runs.NewestJudgedRun(system, key, time.Hour)
	require.NoError(t, err)
	require.Equal(t, red, newest.ID)
	_, err = repositories.Runs.Answer(system, anotherQueuedRun(t, repositories), key, time.Hour, func(current model.Run) (model.Run, error) {
		return current.Answered(*green, key, time.Now())
	})
	require.ErrorIs(t, err, model.ErrConflict, "the answer's re-check orders by the same")
	_, err = pool.Exec(t.Context(), "UPDATE runs SET judged_order = NULL WHERE id = $1", red)
	require.NoError(t, err)
	newest, err = repositories.Runs.NewestJudgedRun(system, key, time.Hour)
	require.NoError(t, err)
	require.Equal(t, green.ID, newest.ID, "a run judged before the order existed is no source")
}

// The answer's own re-check holds the key's units (B130): a newer judged run of another units
// recipe of the same tree, whose declaration alone differs, neither refuses nor replaces the source.
func TestAnAnswerRechecksItsSourceWithinTheSameUnitsDeclaration(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	declared := func(name string, flags ...string) model.Recipe {
		return model.Recipe{
			Name: name, Timeout: 30 * time.Minute, Kind: model.RecipeKindCheck,
			Units: &model.Units{Kind: model.UnitKindGo, Packages: []string{"./..."}, Flags: flags, Timeout: 10 * time.Minute},
		}
	}
	_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{declared("units"), declared("units-race", model.UnitFlagRace)}})
	require.NoError(t, err)
	queued := func(recipe int) uuid.UUID {
		run, err := repositories.Runs.Create(ctx, "builder", func(shared model.Project) (repository.NewRunParameters, error) {
			return repository.NewRunParameters{Recipe: shared.Recipes[recipe], Image: shared.Image, State: model.RunStateQueued, Commit: new(commitHash), RequestedBy: caller.KeyID}, nil
		})
		require.NoError(t, err)
		return run.ID
	}
	system := context.Background()
	executed := func(recipe int, outcome model.Outcome) *model.Run {
		id := queued(recipe)
		_, err := repositories.Runs.Move(system, id, "startRun", func(current model.Run) (model.Run, error) { return current.Started(startOf(current)) })
		require.NoError(t, err)
		run, err := repositories.Runs.Move(system, id, "finishRun", func(current model.Run) (model.Run, error) { return current.Finished(outcome) })
		require.NoError(t, err)
		return run
	}
	green := executed(0, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	executed(1, model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"}) // the other declaration's, newer

	key := green.AnswerKey()
	found, err := repositories.Runs.NewestJudgedRun(system, key, time.Hour)
	require.NoError(t, err)
	require.Equal(t, green.ID, found.ID)
	answered, err := repositories.Runs.Answer(system, queued(0), key, time.Hour, func(current model.Run) (model.Run, error) {
		return current.Answered(*green, key, time.Now())
	})
	require.NoError(t, err, "the other declaration's red is not this key's newest judged run")
	require.Equal(t, &green.ID, answered.AnsweredFrom)
}

// An admin makes a key a cache writer and back, each change audited (INT-001); a revoked or unknown
// key is not found and reads as no writer (B94).
func TestAKeysCacheWriterIsSetAndRead(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	keys := repositories.Keys
	ctx := asAdmin(t, keys)
	member, err := keys.Create(ctx, model.NewAPIKey{Name: "ci", Role: model.RoleMember}, secret.Hash(uuid.NewString()))
	require.NoError(t, err)
	require.False(t, member.CacheWriter, "false by default")
	writer, err := keys.CacheWriter(ctx, member.ID)
	require.NoError(t, err)
	require.False(t, writer)

	set, err := keys.SetCacheWriter(ctx, member.ID, true)
	require.NoError(t, err)
	require.True(t, set.CacheWriter)
	writer, err = keys.CacheWriter(ctx, member.ID)
	require.NoError(t, err)
	require.True(t, writer)
	require.Equal(t, 1, auditRows(t, pool, "setKeyCacheWriter"))

	_, err = keys.Revoke(ctx, member.ID, model.CheckRevocation)
	require.NoError(t, err)
	writer, err = keys.CacheWriter(ctx, member.ID)
	require.NoError(t, err)
	require.False(t, writer, "a revoked key writes no cache")
	_, err = keys.SetCacheWriter(ctx, member.ID, false)
	require.ErrorIs(t, err, model.ErrNotFound, "a revoked key")
	_, err = keys.SetCacheWriter(ctx, uuid.New(), true)
	require.ErrorIs(t, err, model.ErrNotFound)
	writer, err = keys.CacheWriter(ctx, uuid.New())
	require.NoError(t, err)
	require.False(t, writer, "an unknown key")
}
