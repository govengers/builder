package service_test

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth/seal"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

func newSecrets(t *testing.T) *service.OriginSecrets {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	sealer, err := seal.New(&seal.Options{Keys: []seal.Key{{ID: "test", Secret: key}}})
	require.NoError(t, err)
	return service.NewOriginSecrets(sealer)
}

func TestACredentialOpensOnlyForTheOriginAndProjectItWasSealedFor(t *testing.T) {
	t.Parallel()
	secrets := newSecrets(t)
	project := model.Project{ID: uuid.New(), OriginURL: new("https://example.com/a.git")}
	sealed, err := secrets.SealCredential(project, model.OriginCredential{User: "builder", Token: "t0ken"})
	require.NoError(t, err)
	project.Secrets.Credential = &sealed

	opened, found, err := secrets.OpenCredential(project)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, origin.Credential{User: "builder", Token: "t0ken"}, opened)

	samePlace := project
	samePlace.OriginURL = new("https://EXAMPLE.com:443/b.git")
	_, _, err = secrets.OpenCredential(samePlace)
	require.NoError(t, err, "another path on the same scheme, host and port")
	for _, elsewhere := range []string{"https://example.org/a.git", "https://example.com:8443/a.git", "http://example.com/a.git"} {
		moved := project
		moved.OriginURL = new(elsewhere)
		_, _, err := secrets.OpenCredential(moved)
		require.Error(t, err, elsewhere)
	}
	other := project
	other.ID = uuid.New()
	_, _, err = secrets.OpenCredential(other)
	require.Error(t, err, "bound to its row")

	_, found, err = secrets.OpenCredential(model.Project{ID: uuid.New()})
	require.NoError(t, err)
	require.False(t, found, "a public origin has none")
	_, err = service.NewOriginSecrets(nil).SealCredential(project, model.OriginCredential{User: "u", Token: "t"})
	require.ErrorIs(t, err, service.ErrSealingUnavailable)
}

func TestARotatedWebhookSecretKeepsTheFormerOneForADay(t *testing.T) {
	t.Parallel()
	secrets := newSecrets(t)
	project := model.Project{ID: uuid.New()}
	now := time.Now()
	first, err := secrets.RotateWebhookSecret(project, now)
	require.NoError(t, err)
	require.Nil(t, first.FormerUntil)
	project.Secrets = first.Secrets

	second, err := secrets.RotateWebhookSecret(project, now)
	require.NoError(t, err)
	project.Secrets = second.Secrets
	require.Equal(t, now.Add(24*time.Hour), *second.FormerUntil)

	current, former, err := secrets.OpenWebhookSecrets(project, now.Add(time.Hour))
	require.NoError(t, err)
	require.Equal(t, second.Secret, current)
	require.Equal(t, first.Secret, former)
	_, former, err = secrets.OpenWebhookSecrets(project, now.Add(25*time.Hour))
	require.NoError(t, err)
	require.Empty(t, former, "the former secret is valid 24 hours more")
	require.NotEqual(t, first.Secret, second.Secret)
}

func TestTheProjectServiceSealsClearsAndRotatesTheOriginsSecrets(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Secrets: newSecrets(t)})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	created, err := projects.Create(ctx, model.NewProject{
		Name: "private", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)

	withCredential, err := projects.Update(ctx, "private", model.ProjectChange{Credential: &model.OriginCredential{User: "builder", Token: "t0ken"}})
	require.NoError(t, err)
	require.NotNil(t, withCredential.Secrets.Credential)
	require.NotContains(t, *withCredential.Secrets.Credential, "t0ken", "sealed at rest")
	require.Equal(t, created.OriginGeneration+1, withCredential.OriginGeneration, "a credential's change raises the origin generation")

	sameHost, err := projects.Update(ctx, "private", model.ProjectChange{OriginURL: new("https://example.com/b.git")})
	require.NoError(t, err)
	require.NotNil(t, sameHost.Secrets.Credential, "the same scheme, host and port keep it")
	moved, err := projects.Update(ctx, "private", model.ProjectChange{OriginURL: new("https://example.org/a.git")})
	require.NoError(t, err)
	require.Nil(t, moved.Secrets.Credential)
	require.Equal(t, model.CredentialClearedOriginChange, *moved.Secrets.CredentialClearedReason)

	_, err = projects.Update(ctx, "private", model.ProjectChange{Credential: &model.OriginCredential{User: "a:b", Token: "t"}})
	require.ErrorIs(t, err, model.ErrInvalid)
	_, err = projects.Update(ctx, "private", model.ProjectChange{Credential: &model.OriginCredential{User: "u", Token: "t"}})
	require.NoError(t, err)
	cleared, err := projects.Update(ctx, "private", model.ProjectChange{ClearCredential: true})
	require.NoError(t, err)
	require.Equal(t, model.CredentialClearedByAdmin, *cleared.Secrets.CredentialClearedReason)

	rotated, err := projects.RotateWebhookSecret(ctx, "private")
	require.NoError(t, err)
	require.NotEmpty(t, rotated.Secret)
	require.NotNil(t, rotated.Project.Secrets.WebhookSecretRotatedAt)
	require.NotContains(t, *rotated.Project.Secrets.WebhookSecret, rotated.Secret)

	unsealed, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects})
	require.NoError(t, err)
	_, err = unsealed.RotateWebhookSecret(ctx, "private")
	require.ErrorIs(t, err, model.ErrInvalid, "no SEAL_KEYS, no secret")
	_, err = unsealed.Update(ctx, "private", model.ProjectChange{Credential: &model.OriginCredential{User: "u", Token: "t"}})
	require.ErrorIs(t, err, model.ErrInvalid)
}

func TestTheKeyCheckOpensACredentialForItsOrigin(t *testing.T) {
	t.Parallel()
	secrets := newSecrets(t)
	project := model.Project{ID: uuid.New(), OriginURL: new("https://example.com/a.git")}
	sealed, err := secrets.SealCredential(project, model.OriginCredential{User: "builder", Token: "t0ken"})
	require.NoError(t, err)
	stored := model.SealedSecret{KeyID: "test", Project: project.ID, OriginURL: project.OriginURL, Value: sealed}

	_, err = secrets.CheckKeys([]model.SealedSecret{stored})
	require.NoError(t, err)

	moved := stored
	moved.OriginURL = new("https://example.org/a.git")
	_, err = secrets.CheckKeys([]model.SealedSecret{moved})
	require.ErrorContains(t, err, "the keys test of SEAL_KEYS do not open")
	require.NotContains(t, err.Error(), "t0ken")
	_, err = service.NewOriginSecrets(nil).CheckKeys([]model.SealedSecret{stored})
	require.ErrorContains(t, err, "SEAL_KEYS is required")
	_, err = service.NewOriginSecrets(nil).CheckKeys(nil)
	require.NoError(t, err)
	plain := stored
	plain.KeyID, plain.Value = "", "plain text"
	_, err = secrets.CheckKeys([]model.SealedSecret{plain})
	require.ErrorContains(t, err, "a value that is no sealed value", "a key id of none reads as what it is")
}

func TestEveryChangeOfTheOriginsURLClearsTheWebhookSecrets(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Secrets: newSecrets(t)})
	require.NoError(t, err)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	ctx := (&services{keys: keys}).acting(t, model.RoleAdmin)
	_, err = projects.Create(ctx, model.NewProject{
		Name: "hooked", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	})
	require.NoError(t, err)
	_, err = projects.RotateWebhookSecret(ctx, "hooked")
	require.NoError(t, err)
	_, err = projects.RotateWebhookSecret(ctx, "hooked") // a former secret too
	require.NoError(t, err)

	unmoved, err := projects.Update(ctx, "hooked", model.ProjectChange{Image: new("sandbox:2")})
	require.NoError(t, err)
	require.NotNil(t, unmoved.Secrets.WebhookSecret, "a change that leaves the URL keeps it")
	sameHost, err := projects.Update(ctx, "hooked", model.ProjectChange{OriginURL: new("https://example.com/b.git")})

	require.NoError(t, err)
	require.Nil(t, sameHost.Secrets.WebhookSecret, "another repository of the same host: the former hook's admins know the secret")
	require.Nil(t, sameHost.Secrets.FormerWebhookSecret)
}

func TestAWebhookSecretOpensOnlyForItsProject(t *testing.T) {
	t.Parallel()
	secrets := newSecrets(t)
	project := model.Project{ID: uuid.New()}
	rotated, err := secrets.RotateWebhookSecret(project, time.Now())
	require.NoError(t, err)
	project.Secrets = rotated.Secrets
	current, _, err := secrets.OpenWebhookSecrets(project, time.Now())
	require.NoError(t, err)
	require.Equal(t, rotated.Secret, current)

	other := project
	other.ID = uuid.New()
	_, _, err = secrets.OpenWebhookSecrets(other, time.Now())
	require.Error(t, err, "a value moved to another project does not open")
}

func TestAFormerWebhookSecretThatDoesNotOpenHoldsNothingBack(t *testing.T) {
	t.Parallel()
	secrets := newSecrets(t)
	project := model.Project{ID: uuid.New()}
	rotated, err := secrets.RotateWebhookSecret(project, time.Now())
	require.NoError(t, err)
	project.Secrets = rotated.Secrets
	until := time.Now().Add(time.Hour)
	project.Secrets.FormerWebhookSecret, project.Secrets.FormerWebhookSecretUntil = new("v1.gone.AAAA"), &until

	current, former, err := secrets.OpenWebhookSecrets(project, time.Now())

	require.NoError(t, err)
	require.Equal(t, rotated.Secret, current)
	require.Empty(t, former, "its key left SEAL_KEYS: no former secret")
}
