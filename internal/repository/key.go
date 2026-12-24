package repository

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// bootstrapKeyName is the name of the first admin key, the one from configuration.
const bootstrapKeyName = "bootstrap"

// KeyRepository stores the API keys by their hash.
type KeyRepository struct {
	transactions transactions
}

// KeyRepositoryOptions are the dependencies of a KeyRepository; both are required.
type KeyRepositoryOptions struct {
	Pool    *pgxpool.Pool
	Auditor Auditor
}

// NewKeyRepository fails without the pool or the auditor.
func NewKeyRepository(options *KeyRepositoryOptions) (*KeyRepository, error) {
	if options == nil {
		return nil, fmt.Errorf("key repository: options are required")
	}
	created, err := newTransactions(options.Pool, options.Auditor)
	if err != nil {
		return nil, err
	}
	return &KeyRepository{transactions: created}, nil
}

// EnsureBootstrapAdmin stores the first admin key by its hash while no active admin key exists
// (AUTH-008) and answers whether it stored it.
func (r *KeyRepository) EnsureBootstrapAdmin(ctx context.Context, keyHash []byte) (bool, error) {
	var inserted int64
	change := Change{Operation: "ensureBootstrapAdmin"}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		var err error
		inserted, err = queries.InsertBootstrapAPIKey(ctx, sqlc.InsertBootstrapAPIKeyParams{Name: bootstrapKeyName, KeyHash: keyHash})
		return err
	})
	if err != nil {
		return false, fmt.Errorf("ensure the bootstrap admin key: %w", mapError(err))
	}
	return inserted > 0, nil
}

// SignInPerson makes or updates the row of a person the identity provider signed in (B159), with
// an audit row and, by the table's trigger, the change feed of the Keys page. A revoked row stays
// revoked: model.ErrKeyRevoked. keyHash is stored at the first sign-in only.
func (r *KeyRepository) SignInPerson(ctx context.Context, person model.Person, keyHash []byte) (*model.APIKey, error) {
	var signedIn *model.APIKey
	id, name := person.ID(), person.DisplayName()
	change := Change{Operation: "signInPerson", Parameters: map[string]string{"id": id.String(), "name": name, "role": string(person.Role)}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		row, err := queries.UpsertPersonAPIKey(ctx, sqlc.UpsertPersonAPIKeyParams{ID: id, Name: name, Role: string(person.Role), KeyHash: keyHash})
		if errors.Is(err, pgx.ErrNoRows) {
			return model.ErrKeyRevoked
		}
		signedIn = toAPIKey(row)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("sign in person %s: %w", id, mapError(err))
	}
	return signedIn, nil
}

// CountActiveAdmins counts the keys that still authenticate as admin.
func (r *KeyRepository) CountActiveAdmins(ctx context.Context) (int, error) {
	count, err := sqlc.New(r.transactions.database(ctx)).CountActiveAdminKeys(ctx)
	if err != nil {
		return 0, fmt.Errorf("count the active admin keys: %w", err)
	}
	return int(count), nil
}

// Create stores a key by its hash; outside the engine with an audit row of its own (INT-001).
func (r *KeyRepository) Create(ctx context.Context, key model.NewAPIKey, keyHash []byte) (*model.APIKey, error) {
	var created *model.APIKey
	parameters := map[string]string{"name": key.Name, "role": string(key.Role)}
	if key.Projects != nil {
		parameters["projects"] = strings.Join(key.Projects, ",")
	}
	change := Change{Operation: "createKey", Parameters: parameters}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		if err := checkProjectNames(ctx, queries, key.Projects); err != nil {
			return err
		}
		row, err := queries.InsertAPIKey(ctx, sqlc.InsertAPIKeyParams{
			ID: key.ID, Name: key.Name, Role: string(key.Role), KeyHash: keyHash, CreatedBy: callerKeyID(ctx), Projects: key.Projects,
		})
		created = toAPIKey(row)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("create key %q: %w", key.Name, mapError(err))
	}
	return created, nil
}

// SetCacheWriter sets whether the key's green runs write the overlay caches (design B94), with an
// audit row of its own (INT-001); a revoked or unknown key is model.ErrNotFound.
func (r *KeyRepository) SetCacheWriter(ctx context.Context, id uuid.UUID, cacheWriter bool) (*model.APIKey, error) {
	var changed *model.APIKey
	change := Change{Operation: "setKeyCacheWriter", Parameters: map[string]string{"id": id.String(), "cacheWriter": strconv.FormatBool(cacheWriter)}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		row, err := queries.SetAPIKeyCacheWriter(ctx, sqlc.SetAPIKeyCacheWriterParams{ID: id, CacheWriter: cacheWriter})
		changed = toAPIKey(row)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("set key %s's cache writer: %w", id, mapError(err))
	}
	return changed, nil
}

// AllowsAssignment says whether the key's projects take the assignment's (B175); known is false
// where there is no such assignment.
func (r *KeyRepository) AllowsAssignment(ctx context.Context, id, assignment uuid.UUID) (allowed, known bool, err error) {
	allowed, err = sqlc.New(r.transactions.database(ctx)).KeyAllowsAssignment(ctx, sqlc.KeyAllowsAssignmentParams{ID: id, Assignment: assignment})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("read what key %s allows of assignment %s: %w", id, assignment, mapError(err))
	}
	return allowed, true, nil
}

// SetProjects binds an agent key to projects, nil for every project (design B175), with an audit
// row of its own (INT-001); a revoked or unknown key is model.ErrNotFound, a key of another role
// and a name no project has are a *model.ValidationError.
func (r *KeyRepository) SetProjects(ctx context.Context, id uuid.UUID, projects model.KeyProjects) (*model.APIKey, error) {
	var changed *model.APIKey
	parameters := map[string]string{"id": id.String(), "everyProject": "true"}
	if projects != nil {
		parameters = map[string]string{"id": id.String(), "projects": strings.Join(projects, ",")}
	}
	change := Change{Operation: "setKeyProjects", Parameters: parameters}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		locked, err := queries.LockAPIKey(ctx, id)
		switch {
		case err != nil:
			return err
		case locked.RevokedAt != nil:
			return model.ErrNotFound
		case model.Role(locked.Role) != model.RoleAgent:
			return &model.ValidationError{Fields: map[string]string{"projects": model.RuleProjectsOfAgentKeys}}
		}
		if err := checkProjectNames(ctx, queries, projects); err != nil {
			return err
		}
		row, err := queries.SetAPIKeyProjects(ctx, sqlc.SetAPIKeyProjectsParams{ID: id, Projects: projects})
		changed = toAPIKey(row)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("set key %s's projects: %w", id, mapError(err))
	}
	return changed, nil
}

// ProjectNamed says whether the project of that id has one of the names.
func (r *KeyRepository) ProjectNamed(ctx context.Context, project uuid.UUID, names []string) (bool, error) {
	named, err := sqlc.New(r.transactions.database(ctx)).IsProjectNamed(ctx, sqlc.IsProjectNamedParams{ID: project, Names: names})
	if err != nil {
		return false, fmt.Errorf("project %s's name: %w", project, err)
	}
	return named, nil
}

// checkProjectNames refuses a name no project has: a typing mistake would silently take nothing.
func checkProjectNames(ctx context.Context, queries *sqlc.Queries, projects model.KeyProjects) error {
	if projects == nil {
		return nil
	}
	unknown, err := queries.UnknownProjectNames(ctx, projects)
	if err != nil {
		return err
	}
	if len(unknown) > 0 {
		return &model.ValidationError{Fields: map[string]string{"projects": "no project is named " + strings.Join(unknown, ", ")}}
	}
	return nil
}

// CacheWriter says whether the key's green runs write the overlay caches now (design B94): false
// for a revoked or unknown key.
func (r *KeyRepository) CacheWriter(ctx context.Context, id uuid.UUID) (bool, error) {
	writer, err := sqlc.New(r.transactions.database(ctx)).GetAPIKeyCacheWriter(ctx, id)
	if err != nil {
		return false, fmt.Errorf("key %s's cache writer: %w", id, mapError(err))
	}
	return writer, nil
}

// ActiveByHash answers the active key of a presented key's hash, or model.ErrNotFound.
func (r *KeyRepository) ActiveByHash(ctx context.Context, keyHash []byte) (*model.APIKey, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetActiveAPIKeyByHash(ctx, keyHash)
	if err != nil {
		return nil, fmt.Errorf("find a key: %w", mapError(err))
	}
	return toAPIKey(row), nil
}

// ActiveByID answers the active key of that id, or model.ErrNotFound: a revoked key is none.
func (r *KeyRepository) ActiveByID(ctx context.Context, id uuid.UUID) (*model.APIKey, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetActiveAPIKeyByID(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("find key %s: %w", id, mapError(err))
	}
	return toAPIKey(row), nil
}

// Revoke revokes a key after guard approved it with the key and the count of active admin
// keys, all locked in one transaction, so two revocations cannot both pass (INT-006).
func (r *KeyRepository) Revoke(ctx context.Context, id uuid.UUID, guard func(target model.APIKey, activeAdmins int) error) (*model.APIKey, error) {
	var revoked *model.APIKey
	change := Change{Operation: "revokeKey", Parameters: map[string]string{"id": id.String()}}
	// one lock order for every revocation (the active admins, then the acting key, then the
	// target): an acting admin key is among the locked admins, so holding it adds no wait; a
	// person's row is none of them, and the admins' lock orders the revocations all the same
	err := r.transactions.writeHoldingCallerItself(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		if err := writeKind(ctx, queries, kindRevoke); err != nil {
			return err
		}
		activeAdmins, err := queries.LockActiveAdminKeys(ctx)
		if err != nil {
			return err
		}
		if err := holdCaller(ctx, queries); err != nil {
			return err
		}
		locked, err := queries.LockAPIKey(ctx, id)
		if err != nil {
			return err
		}
		target := toAPIKey(locked)
		if err := guard(*target, int(activeAdmins)); err != nil {
			return err
		}
		if !target.Active() {
			revoked = target
			return errNoChange
		}
		row, err := queries.RevokeAPIKey(ctx, sqlc.RevokeAPIKeyParams{ID: id, RevokedBy: callerKeyID(ctx)})
		if err != nil {
			return err
		}
		revoked = toAPIKey(row)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("revoke key %s: %w", id, mapError(err))
	}
	return revoked, nil
}

// List answers the newest keys, revoked ones included, at most 1000.
func (r *KeyRepository) List(ctx context.Context) ([]model.APIKey, error) {
	rows, err := sqlc.New(r.transactions.database(ctx)).ListAPIKeys(ctx)
	if err != nil {
		return nil, fmt.Errorf("list keys: %w", err)
	}
	keys := make([]model.APIKey, 0, len(rows))
	for _, row := range rows {
		keys = append(keys, *toAPIKey(row))
	}
	return keys, nil
}

// callerKeyID is the key ctx acts as, or nil for what builder does on its own.
func callerKeyID(ctx context.Context) *uuid.UUID {
	caller, err := actor.Caller(ctx)
	if err != nil {
		return nil
	}
	return &caller.KeyID
}

func toAPIKey(row sqlc.ApiKey) *model.APIKey {
	return &model.APIKey{
		ID: row.ID, Name: row.Name, Role: model.Role(row.Role), CreatedBy: row.CreatedBy, CreatedAt: row.CreatedAt, RevokedAt: row.RevokedAt,
		CacheWriter: row.CacheWriter, Projects: row.Projects,
	}
}

// ByID answers a key, revoked or not, or model.ErrNotFound.
func (r *KeyRepository) ByID(ctx context.Context, id uuid.UUID) (*model.APIKey, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetAPIKey(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("key %s: %w", id, mapError(err))
	}
	return toAPIKey(row), nil
}
