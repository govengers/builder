package model

import (
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Role is what an API key may do: an admin manages projects and keys, a member requests runs, an
// agent runs them and may do nothing else (B82).
type Role string

// The roles of an API key.
const (
	RoleAdmin  Role = "admin"
	RoleMember Role = "member"
	RoleAgent  Role = "agent"
)

// Roles are every role, in the order the generated clients list them.
func Roles() []Role { return []Role{RoleAdmin, RoleMember, RoleAgent} }

// Valid says whether the role is one of Roles.
func (r Role) Valid() bool { return r == RoleAdmin || r == RoleMember || r == RoleAgent }

// maximumKeyNameLength bounds a key's name, as the database does.
const maximumKeyNameLength = 100

// SystemKeyID is the actor of what builder does on its own: the bootstrap key's creation and
// the moves of a run its executor reports (AUTH-006).
var SystemKeyID = uuid.Nil

// Caller is who a request acts as: the API key it authenticated with.
type Caller struct {
	KeyID uuid.UUID
	Name  string
	Role  Role
}

// IsAdmin says whether the caller holds the admin role.
func (c Caller) IsAdmin() bool { return c.Role == RoleAdmin }

// APIKey is an issued API key, without its secret, which only its hash records.
type APIKey struct {
	ID        uuid.UUID
	Name      string
	Role      Role
	CreatedBy *uuid.UUID // nil for the bootstrap key
	CreatedAt time.Time
	RevokedAt *time.Time
	// CacheWriter says the key's green runs write the overlay caches' next generation (B94), an
	// admin's setting until W5b's clean writer replaces it.
	CacheWriter bool
	// Projects are the only projects an agent key takes work of (B175), nil for every project.
	Projects KeyProjects
}

// Active says whether the key still authenticates.
func (k APIKey) Active() bool { return k.RevokedAt == nil }

// NewAPIKey is a key to issue.
type NewAPIKey struct {
	// ID is the key's id when its creator chose it, nil for one the database picks.
	ID   *uuid.UUID
	Name string
	Role Role
	// Projects bind an agent key to projects (B175), nil for every project.
	Projects KeyProjects
}

// RuleProjectsOfAgentKeys refuses projects on a key of another role.
const RuleProjectsOfAgentKeys = "only an agent key is bound to projects"

// Validate names the fields of the key that break a rule.
func (k NewAPIKey) Validate() error {
	broken := violations{}
	if k.ID != nil && k.ID.Version() == personKeyVersion {
		broken.add("id", "not a version 5 UUID, which names a person (B159)")
	}
	if k.Name == "" || !storableText(k.Name) || utf8.RuneCountInString(k.Name) > maximumKeyNameLength {
		broken.add("name", "1 to 100 characters of valid UTF-8 without NUL")
	}
	if !k.Role.Valid() {
		broken.add("role", "admin, member or agent")
	}
	if k.Projects != nil {
		switch err := k.Projects.Check(); {
		case k.Role != RoleAgent:
			broken.add("projects", RuleProjectsOfAgentKeys)
		case err != nil:
			broken.add("projects", err.Error())
		}
	}
	return broken.err()
}

// IssuedAPIKey is a key just issued, with its secret, which is shown this once.
type IssuedAPIKey struct {
	APIKey
	Secret string
}

// CheckRevocation refuses to revoke the last active admin key (INT-006): nobody could manage
// keys and projects afterwards. activeAdmins counts the active admin keys, target included; a
// person's row is none of them (B159) and may always be revoked.
func CheckRevocation(target APIKey, activeAdmins int) error {
	if target.Active() && target.Role == RoleAdmin && !target.SingleSignOn() && activeAdmins <= 1 {
		return ErrConflict
	}
	return nil
}
