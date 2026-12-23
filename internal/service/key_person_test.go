package service_test

import (
	"testing"

	"github.com/govengers/auth"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// A person's row is no admin key (B159): with only an admin who signs in at the provider, a start
// still wants a real one, and stores the configured one.
func TestAPersonIsNoAdminKeyForTheStart(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	person := model.Person{Issuer: "https://issuer.example.com", Subject: "alex-id", Username: "alex", Role: model.RoleAdmin}
	signedIn, err := keys.SignInPerson(t.Context(), person)
	require.NoError(t, err)
	require.True(t, signedIn.SingleSignOn())
	require.ErrorIs(t, keys.EnsureBootstrapAdmin(t.Context(), ""), service.ErrNoAdminKey)
	require.NoError(t, keys.EnsureBootstrapAdmin(t.Context(), testapplication.AdminKey))
	bootstrap, err := keys.Authenticate(t.Context(), testapplication.AdminKey)
	require.NoError(t, err)
	admin := auth.WithIdentity(t.Context(), actor.IdentityOf(*bootstrap)) // a revocation names who revoked
	_, err = keys.Revoke(admin, bootstrap.ID)
	require.ErrorIs(t, err, model.ErrConflict, "the person does not make the bootstrap key one of two")

	_, err = keys.Revoke(admin, signedIn.ID)
	require.NoError(t, err)
	_, err = keys.SignInPerson(t.Context(), person)
	require.ErrorIs(t, err, model.ErrKeyRevoked)
}
