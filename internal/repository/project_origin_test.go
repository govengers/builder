package repository_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

func TestTheMirroredProjectsAreReadPageByPageInAnySchemeCase(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	projects := repositories.Projects
	projects.SetMirroredPage(2)
	var mirrored []uuid.UUID
	for index, origin := range []string{"https://example.com/a.git", "HTTPS://example.com/b.git", "Https://example.com/c.git", "https://example.com/d.git", "https://example.com/e.git"} {
		created, err := projects.Create(ctx, model.NewProject{
			Name: fmt.Sprintf("mirrored-%d", index), Image: "sandbox:1", OriginURL: new(origin), Recipes: []model.Recipe{checkRecipe()},
			OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
		})
		require.NoError(t, err)
		require.True(t, created.Mirrored(), origin)
		mirrored = append(mirrored, created.ID)
	}
	_, err := projects.Create(ctx, model.NewProject{Name: "fetched-by-ssh", Image: "sandbox:1", OriginURL: new("ssh://example.com/f.git"), Recipes: []model.Recipe{checkRecipe()}})
	require.NoError(t, err)

	read, err := projects.MirroredIDs(ctx)

	require.NoError(t, err)
	require.ElementsMatch(t, mirrored, read, "three pages, the last one short; every https origin, whatever its scheme's case")

	var pages int
	paged, err := projects.MirroredIDsEachPageWithin(ctx, func(ctx context.Context) (context.Context, context.CancelFunc) {
		pages++
		return context.WithCancel(ctx)
	})
	require.NoError(t, err)
	require.ElementsMatch(t, mirrored, paged)
	require.Equal(t, 3, pages, "each page has a bound of its own, not the whole list one")
}

func TestTheOriginSettingsAndGenerationsAreStored(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	projects := repositories.Projects
	created, err := projects.Create(ctx, model.NewProject{
		Name: "mirrored", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"), Recipes: []model.Recipe{checkRecipe()},
		OriginSettings: model.OriginSettings{DefaultBranch: new("main"), ProtectedBranches: []string{"release/*"}},
	})
	require.NoError(t, err)
	require.Equal(t, "main", *created.DefaultBranch)
	require.Equal(t, []string{"release/*"}, created.ProtectedBranches)
	require.Empty(t, created.WarmRecipes)
	require.Zero(t, created.OriginGeneration)

	patterns, err := projects.Update(ctx, "mirrored", func(current model.Project) (model.Project, error) {
		current.ProtectedBranches = []string{"main", "release/*"}
		return current, nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), patterns.OriginGeneration)
	require.Zero(t, patterns.OriginURLGeneration)

	moved, err := projects.Update(ctx, "mirrored", func(current model.Project) (model.Project, error) {
		current.OriginURL = new("https://example.com/b.git")
		return current, nil
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), moved.OriginGeneration)
	require.Equal(t, int64(1), moved.OriginURLGeneration)

	_, err = projects.Create(ctx, model.NewProject{Name: "pushed", Image: "sandbox:1"})
	require.NoError(t, err)
	mirrored, err := projects.MirroredIDs(ctx)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{created.ID}, mirrored, "an https origin with its default branch only")
	byID, err := projects.ByID(ctx, created.ID)
	require.NoError(t, err)
	require.Equal(t, "mirrored", byID.Name)

	generation, err := projects.OriginGeneration(ctx, created.ID)
	require.NoError(t, err)
	require.Equal(t, int64(2), generation)
	read, err := projects.ByName(ctx, "mirrored")
	require.NoError(t, err)
	require.Equal(t, moved.OriginSettings, read.OriginSettings)
	var changes string
	require.NoError(t, pool.QueryRow(t.Context(),
		"SELECT parameters->'changes' FROM livewire_audit WHERE mutation = 'projectChanged' ORDER BY id LIMIT 1").Scan(&changes))
	require.JSONEq(t, `[{"field": "protectedBranches", "before": ["release/*"], "after": ["main", "release/*"]}]`, changes)
}

func TestALaterStatementOfTheBatchDoesNotWaitUnderTheRowsBound(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	for _, name := range []string{"mirrored", "other"} {
		_, err := repositories.Projects.Create(ctx, model.NewProject{Name: name, Image: "sandbox:1", Recipes: []model.Recipe{checkRecipe()}})
		require.NoError(t, err)
	}
	batch, err := pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = batch.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = batch.Exec(t.Context(), "SET LOCAL lock_timeout = '2500ms'") // the batch's own setting
	require.NoError(t, err)

	_, err = repositories.Projects.UpdateWaitingAtMost(livewire.WithTransaction(ctx, batch), "mirrored", 100*time.Millisecond,
		func(current model.Project) (model.Project, error) {
			current.Image = "sandbox:2"
			return current, nil
		})
	require.NoError(t, err)

	var setting string
	require.NoError(t, batch.QueryRow(t.Context(), "SELECT current_setting('lock_timeout')").Scan(&setting))
	require.Equal(t, "2500ms", setting, "the row's bound ended with the row's statement")
	holder, err := pool.Begin(t.Context())
	require.NoError(t, err)
	_, err = holder.Exec(t.Context(), "SELECT 1 FROM projects WHERE name = 'other' FOR UPDATE")
	require.NoError(t, err)
	go func() {
		time.Sleep(400 * time.Millisecond)
		_ = holder.Rollback(context.WithoutCancel(t.Context()))
	}()
	_, err = batch.Exec(t.Context(), "SELECT 1 FROM projects WHERE name = 'other' FOR UPDATE")
	require.NoError(t, err, "a later statement of the batch waits past the row's 100 ms")
	require.NoError(t, batch.Commit(t.Context()))
}

func TestTheSealedSecretsAreOnePerKeyIDAndAnExpiredFormerOneIsNone(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	projects := repositories.Projects
	past, future := time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	for name, secrets := range map[string]model.OriginSecrets{
		"first":  {Credential: new("v1.e.credential"), WebhookSecret: new("v1.b.webhook"), FormerWebhookSecret: new("v1.c.expired"), FormerWebhookSecretUntil: &past},
		"second": {WebhookSecret: new("v1.a.webhook"), FormerWebhookSecret: new("v1.d.former"), FormerWebhookSecretUntil: &future},
		"third":  {WebhookSecret: new("v1.a.another"), FormerWebhookSecret: new("v1.b.former"), FormerWebhookSecretUntil: &future},
	} {
		_, err := projects.Create(ctx, model.NewProject{
			Name: name, Image: "sandbox:1", OriginURL: new("https://example.com/" + name + ".git"), Recipes: []model.Recipe{checkRecipe()},
			OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
		})
		require.NoError(t, err)
		_, err = projects.Update(ctx, name, func(current model.Project) (model.Project, error) {
			current.Secrets = secrets
			return current, nil
		})
		require.NoError(t, err)
	}

	sealed, err := projects.SealedSecrets(ctx)

	require.NoError(t, err)
	keyIDs := make([]string, 0, len(sealed))
	for _, secret := range sealed {
		keyIDs = append(keyIDs, secret.KeyID)
		require.NotNil(t, secret.OriginURL)
	}
	require.Equal(t, []string{"a", "b", "d", "e"}, keyIDs, "one per key ID in use; the expired former secret's key c is in use no more")
	require.True(t, sealed[1].Webhook, "b seals a webhook secret")
	require.False(t, sealed[1].Former, "a current value of a key before a former one: the key is needed")
	require.True(t, sealed[2].Former, "d only seals a former secret")
	require.False(t, sealed[3].Webhook, "e only seals a credential")
}

func TestMoreKeyIDsThanTheBoundRefuseTheStartCheck(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	ctx := asAdmin(t, repositories.Keys)
	projects := repositories.Projects
	_, err := projects.Create(ctx, model.NewProject{
		Name: "keyed", Image: "sandbox:1", OriginURL: new("https://example.com/keyed.git"), Recipes: []model.Recipe{checkRecipe()},
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	_, err = projects.Update(ctx, "keyed", func(current model.Project) (model.Project, error) {
		current.Secrets = model.OriginSecrets{Credential: new("v1.a.credential"), WebhookSecret: new("v1.b.webhook")}
		return current, nil
	})
	require.NoError(t, err)

	projects.SetKeyIDBound(2)
	sealed, err := projects.SealedSecrets(ctx)
	require.NoError(t, err)
	require.Len(t, sealed, 2, "at the bound: every key ID read")
	projects.SetKeyIDBound(1)
	_, err = projects.SealedSecrets(ctx)

	require.ErrorContains(t, err, "more than 1 key IDs in use", "past the bound the check refuses, never passes on a part")
}
