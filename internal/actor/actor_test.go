package actor_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
)

func TestCaller(t *testing.T) {
	t.Parallel()
	key := model.APIKey{ID: uuid.New(), Name: "ci", Role: model.RoleAdmin}
	ctx := auth.WithIdentity(context.Background(), actor.IdentityOf(key))
	caller, err := actor.Caller(ctx)
	require.NoError(t, err)
	require.Equal(t, model.Caller{KeyID: key.ID, Name: "ci", Role: model.RoleAdmin}, caller)
	require.Equal(t, key.ID, actor.KeyID(ctx))

	_, err = actor.Caller(context.Background())
	require.ErrorIs(t, err, auth.ErrUnauthenticated)
	_, err = actor.Caller(auth.WithIdentity(context.Background(), actor.System()))
	require.ErrorIs(t, err, auth.ErrUnauthenticated, "builder's own identity is no caller")
	require.Equal(t, model.SystemKeyID, actor.KeyID(context.Background()))

	member, err := actor.Caller(auth.WithIdentity(context.Background(), actor.IdentityOf(model.APIKey{ID: uuid.New(), Role: model.RoleMember})))
	require.NoError(t, err)
	require.Equal(t, model.RoleMember, member.Role)
}
