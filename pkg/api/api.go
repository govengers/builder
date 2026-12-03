// Package api holds the payload types of the builder API (API-004): what the livewire registry
// answers and accepts, and so what the generated Go client and CLI carry. It imports nothing of
// the server.
package api

import (
	"time"

	"github.com/google/uuid"
)

// Role is what an API key may do.
type Role string

// The roles of an API key.
const (
	RoleAdmin  Role = "admin"
	RoleMember Role = "member"
)

// Roles are every role, in the order the generated clients list them.
func Roles() []Role { return []Role{RoleAdmin, RoleMember} }

// RecipeKind says how much a recipe runs (design B13).
type RecipeKind string

// The kinds of a recipe.
const (
	RecipeKindCheck RecipeKind = "check"
	RecipeKindFull  RecipeKind = "full"
)

// RecipeKinds are every kind, in the order the generated clients list them.
func RecipeKinds() []RecipeKind { return []RecipeKind{RecipeKindCheck, RecipeKindFull} }

// RunState is where a run is.
type RunState string

// The states of a run.
const (
	RunStateWaiting   RunState = "waiting"
	RunStateQueued    RunState = "queued"
	RunStateRunning   RunState = "running"
	RunStateFinished  RunState = "finished"
	RunStateCancelled RunState = "cancelled"
)

// RunStates are every state, in the order the generated clients list them.
func RunStates() []RunState {
	return []RunState{RunStateWaiting, RunStateQueued, RunStateRunning, RunStateFinished, RunStateCancelled}
}

// Verdict is the answer of a finished run (design B14).
type Verdict string

// The verdicts of a finished run.
const (
	VerdictGreen   Verdict = "green"
	VerdictRed     Verdict = "red"
	VerdictErrored Verdict = "errored"
)

// Verdicts are every verdict, in the order the generated clients list them.
func Verdicts() []Verdict { return []Verdict{VerdictGreen, VerdictRed, VerdictErrored} }

// Recipe is a command the server runs to judge a tree: an argument list, never a shell line.
type Recipe struct {
	Name           string     `json:"name" validate:"required"`
	Command        []string   `json:"command" validate:"required,min=1"`
	TimeoutSeconds int        `json:"timeoutSeconds" validate:"required,min=1,max=86400"`
	Kind           RecipeKind `json:"kind" validate:"required,oneof=check full"`
}

// ProjectItem is a project as every read answers it; Name is a slug that never changes, the
// project's name in its git URL /git/<name>.git and in the API (design B60).
type ProjectItem struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Image     string    `json:"image"`
	OriginURL *string   `json:"originUrl"`
	Recipes   []Recipe  `json:"recipes"`
	CreatedBy uuid.UUID `json:"createdBy"`
	UpdatedBy uuid.UUID `json:"updatedBy"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// CreateProjectRequest creates a project.
type CreateProjectRequest struct {
	Name      string   `json:"name" validate:"required"`
	Image     string   `json:"image" validate:"required"`
	OriginURL *string  `json:"originUrl,omitempty"`
	Recipes   []Recipe `json:"recipes,omitempty" validate:"dive"`
}

// UpdateProjectRequest changes the fields it carries; clearOriginUrl removes the origin, recipes
// replaces every recipe.
type UpdateProjectRequest struct {
	Image          *string  `json:"image,omitempty"`
	OriginURL      *string  `json:"originUrl,omitempty"`
	ClearOriginURL bool     `json:"clearOriginUrl,omitempty"`
	Recipes        []Recipe `json:"recipes,omitempty" validate:"omitempty,dive"`
}

// ProjectParameters name one project.
type ProjectParameters struct {
	Name string `path:"name"`
}

// RunItem is a run as every read answers it. Command, timeoutSeconds, kind and image are what the
// run copied when it was requested (design B61); imageDigest is null until a sandbox started.
// Verdict and the times of the states it has not reached are null; exitCode is null until the
// recipe exited; createdAt is the request's time.
type RunItem struct {
	ID             uuid.UUID  `json:"id"`
	Project        string     `json:"project"`
	Recipe         string     `json:"recipe"`
	Command        []string   `json:"command"`
	TimeoutSeconds int        `json:"timeoutSeconds"`
	Kind           RecipeKind `json:"kind"`
	Image          string     `json:"image"`
	ImageDigest    *string    `json:"imageDigest"`
	State          RunState   `json:"state"`
	Verdict        *Verdict   `json:"verdict"`
	Commit         *string    `json:"commit"`
	Tree           *string    `json:"tree"`
	ExitCode       *int       `json:"exitCode"`
	Summary        string     `json:"summary"`
	RequestedBy    uuid.UUID  `json:"requestedBy"`
	// RequestedByName is the name of the key that requested the run.
	RequestedByName string     `json:"requestedByName"`
	CancelledBy     *uuid.UUID `json:"cancelledBy"`
	CreatedAt       time.Time  `json:"createdAt"`
	QueuedAt        *time.Time `json:"queuedAt"`
	StartedAt       *time.Time `json:"startedAt"`
	FinishedAt      *time.Time `json:"finishedAt"`
	CancelledAt     *time.Time `json:"cancelledAt"`
	// Fresh is a run that executes whatever the record holds; Replayed one answered from the
	// record (design B74): green from SourceRun, an executed run, which saved SavedSeconds.
	Fresh        bool       `json:"fresh"`
	Replayed     bool       `json:"replayed"`
	SourceRun    *uuid.UUID `json:"sourceRun"`
	SavedSeconds *int       `json:"savedSeconds"`
	// FilesPrunedAt is when housekeeping took the run's log and its accepted ref (design B75); the
	// run's record stays, its log is gone.
	FilesPrunedAt *time.Time `json:"filesPrunedAt"`
}

// HousekeepingItem is a requested housekeeping pass (design B75): the job that runs it.
type HousekeepingItem struct {
	JobID uuid.UUID `json:"jobId"`
}

// RequestRunRequest requests a run of a project's recipe; ref is a commit on the project's
// origin, which queues the run at once (design B11). Fresh executes the run even when the record
// could answer it (design B74).
type RequestRunRequest struct {
	Project string  `json:"project" validate:"required"`
	Recipe  string  `json:"recipe" validate:"required"`
	Ref     *string `json:"ref,omitempty"`
	Fresh   *bool   `json:"fresh,omitempty"`
}

// RequestedRunItem is a run just requested: the run, the ref its snapshot is pushed to and,
// for a run that waits for its push, the push token, shown this once (design B10).
type RequestedRunItem struct {
	ID        uuid.UUID `json:"id"`
	Run       RunItem   `json:"run"`
	RefName   string    `json:"refName"`
	PushToken *string   `json:"pushToken"`
}

// RunParameters name one run.
type RunParameters struct {
	ID uuid.UUID `path:"id"`
}

// KeyItem is an API key without its secret.
type KeyItem struct {
	ID        uuid.UUID  `json:"id"`
	Name      string     `json:"name"`
	Role      Role       `json:"role"`
	CreatedBy *uuid.UUID `json:"createdBy"`
	CreatedAt time.Time  `json:"createdAt"`
	RevokedAt *time.Time `json:"revokedAt"`
}

// CreateKeyRequest issues an API key.
type CreateKeyRequest struct {
	Name string `json:"name" validate:"required"`
	Role Role   `json:"role" validate:"required,oneof=admin member"`
}

// IssuedKeyItem is a key just issued; Key is shown this once.
type IssuedKeyItem struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Role      Role      `json:"role"`
	Key       string    `json:"key"`
	CreatedAt time.Time `json:"createdAt"`
}

// KeyParameters name one API key.
type KeyParameters struct {
	ID uuid.UUID `path:"id"`
}
