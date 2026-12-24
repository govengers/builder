package repository_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/secret"
	"github.com/govengers/builder/internal/testapplication"
)

// otherCommit is a ref other than commitHash.
const otherCommit = "89abcdef0123456789abcdef0123456789abcdef"

// ask is what one request of a run asks: a push carries a token's hash, a run with a ref its
// commit.
type ask struct {
	recipe string
	fresh  bool
	first  bool
	commit *string
	token  []byte
}

func pushOf(recipe string) ask {
	return ask{recipe: recipe, token: secret.Hash(uuid.NewString())}
}

func refOf(commit string) ask {
	return ask{recipe: "check", commit: new(commit)}
}

// requester sends requests of runs of a project (builder unless set) under one key, either looked up by their
// request id first (as the service does) or straight into the insert, whose conflict is what two
// first requests at once meet (B131).
type requester struct {
	t        *testing.T
	runs     *repository.RunRepository
	caller   uuid.UUID
	lookedUp bool
	project  string
}

func newRequester(t *testing.T, repositories *testapplication.Repositories, lookedUp bool) (requester, context.Context) {
	t.Helper()
	ctx := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	_, err = repositories.Projects.Create(ctx, model.NewProject{
		Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe(), {Name: "lint", Command: []string{"just", "lint"}, Timeout: checkRecipe().Timeout, Kind: model.RecipeKindCheck}},
	})
	require.NoError(t, err)
	return requester{t: t, runs: repositories.Runs, caller: caller.KeyID, lookedUp: lookedUp, project: "builder"}, ctx
}

func (r requester) request(ctx context.Context, requestID uuid.UUID, asked ask) (repository.CreatedRun, error) {
	var repeat *repository.Repeat
	if r.lookedUp {
		repeat = &repository.Repeat{RequestedBy: r.caller, RequestID: requestID, Recipe: asked.recipe, Fresh: asked.fresh, First: asked.first, Commit: asked.commit, PushTokenHash: asked.token}
	}
	return r.runs.Request(ctx, r.project, repeat, func(project model.Project) (repository.NewRunParameters, error) {
		recipe, found := project.Recipe(asked.recipe)
		require.True(r.t, found)
		return repository.NewRunParameters{
			Recipe: recipe, Image: project.Image, Fresh: asked.fresh, First: asked.first, State: model.RunStateWaiting, Commit: asked.commit,
			PushTokenHash: asked.token, RequestedBy: r.caller, RequestID: &requestID,
		}, nil
	})
}

var bothPaths = []struct {
	name     string
	lookedUp bool
}{{name: "looked up", lookedUp: true}, {name: "on the insert's conflict", lookedUp: false}}

// A repeat under a request id that asks something else than its first request is a conflict,
// whichever way it meets the first run: another recipe, fresh, another ref, a push under a ref's
// id and a ref under a push's id (B131).
func TestARepeatThatAsksSomethingElseIsAConflict(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name          string
		first, second ask
	}{
		{name: "another recipe", first: pushOf("check"), second: pushOf("lint")},
		{name: "fresh", first: pushOf("check"), second: ask{recipe: "check", fresh: true, token: secret.Hash("fresh")}},
		{name: "no longer fresh", first: ask{recipe: "check", fresh: true, token: secret.Hash("fresh")}, second: pushOf("check")},
		{name: "first", first: pushOf("check"), second: ask{recipe: "check", first: true, token: secret.Hash("first")}},
		{name: "no longer first", first: ask{recipe: "check", first: true, token: secret.Hash("first")}, second: pushOf("check")},
		{name: "another ref", first: refOf(commitHash), second: refOf(otherCommit)},
		{name: "a push under a ref's id", first: refOf(commitHash), second: pushOf("check")},
		{name: "a ref under a push's id", first: pushOf("check"), second: refOf(commitHash)},
	}
	for _, path := range bothPaths {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			repositories, _ := testapplication.NewRepositories(t, postgres)
			requests, ctx := newRequester(t, repositories, path.lookedUp)
			for _, testCase := range testCases {
				requestID := uuid.New()
				first, err := requests.request(ctx, requestID, testCase.first)
				require.NoError(t, err, testCase.name)

				_, err = requests.request(ctx, requestID, testCase.second)

				require.ErrorIs(t, err, repository.ErrOtherRequest, testCase.name)
				hash, err := repositories.Runs.PushTokenHash(t.Context(), first.Run.ID)
				require.NoError(t, err)
				require.Equal(t, testCase.first.token, hash, "%s: the first run is untouched", testCase.name)
			}
		})
	}
}

// A repeat answers the run its first request created: while the run waits for its push it takes
// the repeat's token; once the push arrived it keeps its token and gives none (B131). A repeat of
// a run with a ref answers that run.
func TestARepeatAnswersItsRunAndReplacesOnlyAWaitingToken(t *testing.T) {
	t.Parallel()
	for _, path := range bothPaths {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			repositories, pool := testapplication.NewRepositories(t, postgres)
			requests, ctx := newRequester(t, repositories, path.lookedUp)
			requestID := uuid.New()
			first, err := requests.request(ctx, requestID, pushOf("check"))
			require.NoError(t, err)
			require.False(t, first.Repeated)

			replacing := pushOf("check")
			again, err := requests.request(ctx, requestID, replacing)
			require.NoError(t, err)
			require.Equal(t, first.Run.ID, again.Run.ID)
			require.True(t, again.Repeated)
			require.True(t, again.TokenTaken, "the waiting run took the repeat's token")
			requireHash(t, repositories, first.Run.ID, replacing.token)

			_, err = repositories.Runs.Move(context.Background(), first.Run.ID, "queueRun", func(current model.Run) (model.Run, error) {
				return current.Queued(model.Snapshot{Commit: commitHash, Tree: commitHash})
			})
			require.NoError(t, err)
			afterPush, err := requests.request(ctx, requestID, pushOf("check"))
			require.NoError(t, err)
			require.Equal(t, first.Run.ID, afterPush.Run.ID)
			require.True(t, afterPush.Repeated)
			require.False(t, afterPush.TokenTaken, "a run that got its push gives no token")
			requireHash(t, repositories, first.Run.ID, replacing.token)

			byRef := uuid.New()
			ref, err := requests.request(ctx, byRef, refOf(commitHash))
			require.NoError(t, err)
			repeatedRef, err := requests.request(ctx, byRef, refOf(commitHash))
			require.NoError(t, err)
			require.Equal(t, ref.Run.ID, repeatedRef.Run.ID)
			require.True(t, repeatedRef.Repeated)
			require.False(t, repeatedRef.TokenTaken, "a run with a ref has no token to take")

			require.Equal(t, []map[string]string{
				{"project": "builder", "run": first.Run.ID.String()},
				{"project": "builder", "run": first.Run.ID.String(), "repeated": "true", "pushTokenReplaced": "true"},
				{"project": "builder", "run": first.Run.ID.String(), "repeated": "true", "pushTokenReplaced": "false"},
				{"project": "builder", "run": ref.Run.ID.String()},
				{"project": "builder", "run": ref.Run.ID.String(), "repeated": "true", "pushTokenReplaced": "false"},
			}, requestAudits(t, pool), "each audit row names the run, a repeat as such")
		})
	}
}

// A request id belongs to its key and its project: the same id sent by another key, or for
// another project, makes a run of its own and leaves the first run's token alone (B131).
func TestARequestIDIsTheKeysAndTheProjects(t *testing.T) {
	t.Parallel()
	for _, path := range bothPaths {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			repositories, _ := testapplication.NewRepositories(t, postgres)
			requests, ctx := newRequester(t, repositories, path.lookedUp)
			requestID := uuid.New()
			asked := pushOf("check")
			first, err := requests.request(ctx, requestID, asked)
			require.NoError(t, err)

			otherKeyContext := asAdmin(t, repositories.Keys)
			otherKey, err := actor.Caller(otherKeyContext)
			require.NoError(t, err)
			byOtherKey := requests
			byOtherKey.caller = otherKey.KeyID
			fromOtherKey, err := byOtherKey.request(otherKeyContext, requestID, pushOf("check"))
			require.NoError(t, err)

			_, err = repositories.Projects.Create(ctx, model.NewProject{Name: "other", Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
			require.NoError(t, err)
			inOtherProject := requests
			inOtherProject.project = "other"
			fromOtherProject, err := inOtherProject.request(ctx, requestID, pushOf("check"))
			require.NoError(t, err)

			for name, created := range map[string]repository.CreatedRun{"another key": fromOtherKey, "another project": fromOtherProject} {
				require.NotEqual(t, first.Run.ID, created.Run.ID, name)
				require.False(t, created.Repeated, name)
			}
			requireHash(t, repositories, first.Run.ID, asked.token)
		})
	}
}

// A repeat is answered by its run before the project is asked anything: a repeat whose recipe
// the project lost since still answers its run (B131).
func TestARepeatIsLookedUpBeforeTheProjectIsAsked(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	requests, ctx := newRequester(t, repositories, true)
	requestID := uuid.New()
	first, err := requests.request(ctx, requestID, pushOf("check"))
	require.NoError(t, err)

	again, err := requests.runs.Request(ctx, "builder", &repository.Repeat{
		RequestedBy: requests.caller, RequestID: requestID, Recipe: "check", PushTokenHash: secret.Hash("again"),
	}, func(model.Project) (repository.NewRunParameters, error) {
		t.Error("a repeat never asks the project")
		return repository.NewRunParameters{}, nil
	})

	require.NoError(t, err)
	require.Equal(t, first.Run.ID, again.Run.ID)
}

func requireHash(t *testing.T, repositories *testapplication.Repositories, runID uuid.UUID, want []byte) {
	t.Helper()
	hash, err := repositories.Runs.PushTokenHash(t.Context(), runID)
	require.NoError(t, err)
	require.Equal(t, want, hash)
}

// requestAudits answers the parameters of the requestRun audit rows in their order.
func requestAudits(t *testing.T, pool *pgxpool.Pool) []map[string]string {
	t.Helper()
	rows, err := pool.Query(t.Context(), "SELECT parameters FROM livewire_audit WHERE mutation = 'requestRun' ORDER BY id")
	require.NoError(t, err)
	defer rows.Close()
	var audits []map[string]string
	for rows.Next() {
		var encoded []byte
		require.NoError(t, rows.Scan(&encoded))
		var parameters map[string]string
		require.NoError(t, json.Unmarshal(encoded, &parameters))
		audits = append(audits, parameters)
	}
	require.NoError(t, rows.Err())
	return audits
}
