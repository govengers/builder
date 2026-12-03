// Package actor reads who a request acts as from its context (AUTH-006): the API key whose
// identity govengers/auth put there.
package actor

import (
	"context"
	"slices"

	"github.com/google/uuid"
	"github.com/govengers/auth"

	"github.com/govengers/builder/internal/model"
)

// ProviderAPIKey is the provider of an API key's identity.
const ProviderAPIKey = auth.ProviderAPIKey

// systemIdentity is the identity of what builder does on its own (model.SystemKeyID).
var systemIdentity = auth.Identity{Provider: "system", Subject: "builder", Username: "builder", Active: true}

// IdentityOf is the auth identity of an API key: the key's id as subject and user, its name and
// its one role.
func IdentityOf(key model.APIKey) *auth.Identity {
	return &auth.Identity{
		Provider: ProviderAPIKey, Subject: key.ID.String(), UserID: key.ID, Username: key.Name,
		Roles: []string{string(key.Role)}, Active: key.Active(),
	}
}

// System is the identity of what builder does on its own.
func System() *auth.Identity { return systemIdentity.Clone() }

// Caller is who ctx acts as; without an API key's identity it is auth.ErrUnauthenticated.
func Caller(ctx context.Context) (model.Caller, error) {
	identity := auth.IdentityFrom(ctx)
	if identity == nil || identity.Provider != ProviderAPIKey || identity.UserID == uuid.Nil {
		return model.Caller{}, auth.ErrUnauthenticated
	}
	role := model.RoleMember
	if slices.Contains(identity.Roles, string(model.RoleAdmin)) {
		role = model.RoleAdmin
	}
	return model.Caller{KeyID: identity.UserID, Name: identity.Username, Role: role}, nil
}

// KeyID is the id of the key ctx acts as, or model.SystemKeyID outside a request.
func KeyID(ctx context.Context) uuid.UUID {
	caller, err := Caller(ctx)
	if err != nil {
		return model.SystemKeyID
	}
	return caller.KeyID
}
