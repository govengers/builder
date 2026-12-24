// Package service holds builder's business logic (ARC-001), transport-agnostic: the livewire
// registry, the authentication and the executor of a later package call these methods.
package service

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/secret"
)

// minimumBootstrapKeyLength is the shortest key the configuration may give as the first admin
// key: about 190 bits in the base64 a generator prints.
const minimumBootstrapKeyLength = 32

// CheckBootstrapKey says whether the configuration's first admin key can be stored; "" is none.
// It is stored once the server leads, so the settings are checked with this before.
func CheckBootstrapKey(key string) error {
	if key != "" && (len(key) < minimumBootstrapKeyLength || strings.TrimSpace(key) != key) {
		return fmt.Errorf("BOOTSTRAP_ADMIN_KEY: at least %d bytes without surrounding spaces: %w", minimumBootstrapKeyLength, model.ErrInvalid)
	}
	return nil
}

// ErrNoAdminKey is a start without an active admin key and without one in the configuration:
// nobody could manage builder.
var ErrNoAdminKey = errors.New("no active admin key: set BOOTSTRAP_ADMIN_KEY for the first start")

// KeyService issues, resolves and revokes API keys.
type KeyService struct {
	keys *repository.KeyRepository
}

// KeyServiceOptions are the dependencies of a KeyService.
type KeyServiceOptions struct {
	KeyRepository *repository.KeyRepository // required
}

// NewKeyService fails without the KeyRepository.
func NewKeyService(options *KeyServiceOptions) (*KeyService, error) {
	if options == nil || options.KeyRepository == nil {
		return nil, errors.New("key service: KeyRepository is required")
	}
	return &KeyService{keys: options.KeyRepository}, nil
}

// EnsureBootstrapAdmin stores the configured key as the first admin key while no active admin
// key exists (AUTH-008); an empty key is none. It fails with ErrNoAdminKey when no active admin
// key exists afterwards.
func (s *KeyService) EnsureBootstrapAdmin(ctx context.Context, key string) error {
	if key != "" {
		if err := CheckBootstrapKey(key); err != nil {
			return err
		}
		stored, err := s.keys.EnsureBootstrapAdmin(ctx, secret.Hash(key))
		if err != nil {
			return err
		}
		wideevent.FromContext(ctx).Bool("key.bootstrap_stored", stored)
	}
	admins, err := s.keys.CountActiveAdmins(ctx)
	if err != nil {
		return err
	}
	if admins == 0 {
		return ErrNoAdminKey
	}
	return nil
}

// Authenticate answers the active key a presented key is, or model.ErrNotFound.
func (s *KeyService) Authenticate(ctx context.Context, presented string) (*model.APIKey, error) {
	return s.keys.ActiveByHash(ctx, secret.Hash(presented))
}

// Active answers the key of that id while it is active, or model.ErrNotFound: what a browser
// session signed in with a key re-checks (internal/authentication).
func (s *KeyService) Active(ctx context.Context, id uuid.UUID) (*model.APIKey, error) {
	return s.keys.ActiveByID(ctx, id)
}

// SignInPerson answers the row of a person the identity provider signed in, made at the first
// sign-in (design B159); a revoked one is model.ErrKeyRevoked.
func (s *KeyService) SignInPerson(ctx context.Context, person model.Person) (*model.APIKey, error) {
	unkept := make([]byte, 32) // the hash of a key nobody ever holds: the row authenticates no key
	_, _ = rand.Read(unkept)   // crypto/rand.Read never fails (Go 1.24)
	signedIn, err := s.keys.SignInPerson(ctx, person, secret.Hash(string(unkept)))
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("key.id", signedIn.ID).String("key.role", string(signedIn.Role))
	return signedIn, nil
}

// Create issues a key; its secret is in the answer only.
func (s *KeyService) Create(ctx context.Context, key model.NewAPIKey) (*model.IssuedAPIKey, error) {
	key.Projects = key.Projects.Sorted()
	if err := key.Validate(); err != nil {
		return nil, err
	}
	issued, err := secret.Generate(secret.PrefixAPIKey)
	if err != nil {
		return nil, err
	}
	created, err := s.keys.Create(ctx, key, issued.Hash)
	if err != nil {
		return nil, err
	}
	wideevent.FromContext(ctx).UUID("key.id", created.ID).String("key.role", string(created.Role))
	return &model.IssuedAPIKey{APIKey: *created, Secret: issued.Text}, nil
}

// Revoke revokes a key; the last active admin key stays (model.CheckRevocation). Revoking a
// revoked key answers it as it is.
func (s *KeyService) Revoke(ctx context.Context, id uuid.UUID) (*model.APIKey, error) {
	wideevent.FromContext(ctx).UUID("key.id", id)
	return s.keys.Revoke(ctx, id, model.CheckRevocation)
}

// SetCacheWriter sets whether the key's green runs write the overlay caches' next generation (B94);
// a revoked or unknown key is model.ErrNotFound.
func (s *KeyService) SetCacheWriter(ctx context.Context, id uuid.UUID, cacheWriter bool) (*model.APIKey, error) {
	wideevent.FromContext(ctx).UUID("key.id", id).Bool("key.cache_writer", cacheWriter)
	return s.keys.SetCacheWriter(ctx, id, cacheWriter)
}

// SetProjects binds an active agent key to the projects (B175); model.EveryProject unbinds it. A
// revoked or unknown key is model.ErrNotFound.
func (s *KeyService) SetProjects(ctx context.Context, id uuid.UUID, binding model.ProjectBinding) (*model.APIKey, error) {
	projects, err := binding.Projects()
	if err != nil {
		return nil, err
	}
	we := wideevent.FromContext(ctx).UUID("key.id", id).Bool("key.every_project", projects == nil)
	if projects != nil {
		we.String("key.projects", strings.Join(projects, ","))
	}
	return s.keys.SetProjects(ctx, id, projects)
}

// Allows says whether the key's projects, when it is bound to any, hold the project of that id
// (B175).
func (s *KeyService) Allows(ctx context.Context, key model.APIKey, project uuid.UUID) (bool, error) {
	if key.Projects == nil {
		return true, nil
	}
	return s.keys.ProjectNamed(ctx, project, key.Projects)
}

// CacheWriter says whether the key's green runs write the overlay caches now (B94): false for a
// revoked or unknown key.
func (s *KeyService) CacheWriter(ctx context.Context, id uuid.UUID) (bool, error) {
	return s.keys.CacheWriter(ctx, id)
}

// List answers the newest keys, revoked ones included.
func (s *KeyService) List(ctx context.Context) ([]model.APIKey, error) {
	return s.keys.List(ctx)
}
