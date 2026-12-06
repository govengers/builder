package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/livewire"
	"github.com/govengers/livewire/query"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// ProjectService runs the projects and their recipes. Who may change them is the registry's
// static check (admin); every key reads them.
type ProjectService struct {
	projects         *repository.ProjectRepository
	mirror           originChanges
	locks            *ProjectLocks
	leadership       resetFence
	mirrorResetBound time.Duration
	rowLockTimeout   time.Duration
	fetches          fetchRequests
	secrets          *OriginSecrets
	trust            trustDrops
}

// trustDrops drop a project's trust index in a change of its origin generation, before the change
// takes effect for trust, and rebuild it once the change is through (TrustService, B114).
type trustDrops interface {
	Drop(project uuid.UUID)
	Rebuild(project uuid.UUID)
}

// resetFence ends a mirror's reset when the server stops leading (leadership.Leader): a reset under
// a server that no longer leads holds the project's lock for nothing.
type resetFence interface {
	FenceContext(ctx context.Context) (context.Context, context.CancelFunc)
}

// fetchRequester asks for a fetch of a project's origin (OriginService).
type fetchRequester interface {
	Request(project uuid.UUID)
}

// fetchRequests ask for a fetch and say whether the server can mirror at all (OriginService).
type fetchRequests interface {
	fetchRequester
	// Mirrors is nil when the server can mirror an origin, the reason otherwise (B111).
	Mirrors() error
}

// originChanges remove the former origin's mirror when a project's origin changes (B110), before
// the change commits (MirrorPublisher).
type originChanges interface {
	ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error
}

// ProjectServiceOptions are the dependencies of a ProjectService.
type ProjectServiceOptions struct {
	ProjectRepository *repository.ProjectRepository // required
	// Mirror is the origin mirror's publisher; without it a change of the origin leaves the mirror
	// to the next fetch's mark (B111).
	Mirror originChanges
	// Locks are the projects' admission boundaries (B114), required with Mirror: the reset runs
	// under the project's.
	Locks *ProjectLocks
	// Leadership, required with Mirror, ends a mirror's reset when the server stops leading (its
	// shutdown included): the reset does not end with the request that asked for it.
	Leadership resetFence
	// MirrorResetBound bounds a mirror's reset; 0 is two minutes.
	MirrorResetBound time.Duration
	// RowLockTimeout bounds the wait for the project's row under its lock; 0 is 5 s (B110).
	RowLockTimeout time.Duration
	// Fetches take the admin's fetchOrigin (B112 (3)). A project created with a mirrored origin and
	// a change of its origin generation reach the origin service through the change feed, after
	// their commits (B112 (4)).
	Fetches fetchRequests
	// Secrets seal the origin's credential and webhook secret; without SEAL_KEYS they refuse both.
	Secrets *OriginSecrets
	// Trust is the trust index (B114); nil keeps none.
	Trust trustDrops
}

// NewProjectService fails without the ProjectRepository, and with a Mirror but no Locks.
func NewProjectService(options *ProjectServiceOptions) (*ProjectService, error) {
	if options == nil || options.ProjectRepository == nil || options.Mirror != nil && (options.Locks == nil || options.Leadership == nil) {
		return nil, errors.New("project service: ProjectRepository is required, and Locks and Leadership with a Mirror")
	}
	return &ProjectService{
		projects: options.ProjectRepository, mirror: options.Mirror, locks: options.Locks, leadership: options.Leadership,
		mirrorResetBound: cmp.Or(options.MirrorResetBound, defaultMirrorResetBound),
		rowLockTimeout:   cmp.Or(options.RowLockTimeout, defaultRowLockTimeout),
		fetches:          options.Fetches, secrets: cmp.Or(options.Secrets, NewOriginSecrets(nil)), trust: options.Trust,
	}, nil
}

// FetchOrigin asks for a fetch of the project's origin now (B112 (3)); a project without a
// mirrored origin is model.ErrInvalid, a server that cannot mirror model.ErrConflict.
func (s *ProjectService) FetchOrigin(ctx context.Context, name string) (*model.Project, error) {
	wideevent.FromContext(ctx).String("project.name", name)
	project, err := s.projects.ByName(ctx, name)
	if err != nil {
		return nil, err
	}
	if !project.Mirrored() || project.DefaultBranch == nil {
		return nil, &model.ValidationError{Fields: map[string]string{"name": "a project whose https origin has its default branch"}}
	}
	if s.fetches == nil {
		return nil, fmt.Errorf("%w: the server fetches no origin", model.ErrConflict)
	}
	if err := s.fetches.Mirrors(); err != nil {
		return nil, fmt.Errorf("%w: %w", model.ErrConflict, err)
	}
	s.fetches.Request(project.ID)
	return project, nil
}

// Fields are the fields a project read filters, sorts and searches by.
func (s *ProjectService) Fields() query.Fields { return repository.ProjectFields() }

// List reads one page of projects.
func (s *ProjectService) List(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Project], error) {
	return s.projects.List(ctx, listQuery)
}

// Get answers the project the query names.
func (s *ProjectService) Get(ctx context.Context, listQuery *query.ListQuery) (*model.Project, error) {
	return s.projects.Get(ctx, listQuery)
}

// ByName resolves a project's name to the project, once per request (B60), or
// model.ErrNotFound.
func (s *ProjectService) ByName(ctx context.Context, name string) (*model.Project, error) {
	return s.projects.ByName(ctx, name)
}

// Create creates a project; a taken name is model.ErrConflict.
func (s *ProjectService) Create(ctx context.Context, project model.NewProject) (*model.Project, error) {
	wideevent.FromContext(ctx).String("project.name", project.Name)
	project = project.WithDefaults()
	if err := project.Validate(); err != nil {
		return nil, err
	}
	return s.projects.Create(ctx, project)
}

// defaultMirrorResetBound bounds a mirror's reset, which holds the project's lock. A reset is one
// ref transaction over every mirror branch: at the mirror's bound of 20 000 branches (both steps'
// ORIGIN_MAXIMUM_BRANCHES) it took 7.6 s through the service and up to 17 s on a loaded machine;
// two minutes leaves seven times that, and ends a git that hangs on a stalled disk.
const defaultMirrorResetBound = 2 * time.Minute

// defaultRowLockTimeout bounds a change's wait for its project's row under the project's lock: the
// engine's transaction of a batch whose earlier call holds the row may itself wait for that lock,
// a cycle PostgreSQL cannot see; the wait ends as a conflict the admin repeats (B110).
const defaultRowLockTimeout = 5 * time.Second

// errGenerationsMoved is a change read without the project's lock whose row, once locked, moves
// the origin's generations: it is applied again under the lock.
var errGenerationsMoved = errors.New("the change moves the origin's generations")

// errOriginChangedMeanwhile is a row whose origin moved between the read under the project's lock
// and its transaction: a change outside the lock, which none moving the generations is.
var errOriginChangedMeanwhile = errors.New("the project's origin changed meanwhile")

// Update changes a project's settings; its name never changes. A change that moves the origin's
// generations (B110: its URL, default branch or protected patterns) runs under the project's lock:
// a change of the URL empties the mirror and marks it with the new URL generation before the
// change commits, so no fetch of the former origin publishes afterwards and a lost commit leaves an
// empty mirror, never the former origin's heads under the new settings. Every other change takes
// no lock.
//
// Which kind a change is, is decided on a plain read: the row is locked (FOR UPDATE, until the
// engine commits) only by the statements that write it, after the project's lock and the reset, so
// no run request or reference to the project waits for a reset. The project's lock and the row can
// still be taken in both orders: a batch's earlier call holds the row when a later one asks for
// the lock, while another change holds the lock and asks for the row. PostgreSQL cannot see that
// cycle, so neither wait is unbounded: the lock is waited for no longer than the request, and the
// row under the lock no longer than RowLockTimeout (5 s), after which the change ends as a
// conflict (409) that the admin repeats.
func (s *ProjectService) Update(ctx context.Context, name string, change model.ProjectChange) (*model.Project, error) {
	wideevent.FromContext(ctx).String("project.name", name)
	apply := func(base model.Project) (model.Project, error) { return s.applied(change, base) }
	if s.mirror == nil {
		return s.projects.Update(ctx, name, apply)
	}
	current, err := s.projects.ByName(ctx, name)
	if err != nil {
		return nil, err
	}
	if changed, err := apply(*current); err == nil && generationsMove(changed, *current) {
		return s.updateOrigin(ctx, name, change)
	}
	updated, err := s.projects.Update(ctx, name, func(locked model.Project) (model.Project, error) {
		changed, err := apply(locked)
		if err == nil && generationsMove(changed, locked) {
			return changed, errGenerationsMoved
		}
		return changed, err
	})
	if !errors.Is(err, errGenerationsMoved) {
		return updated, err
	}
	return s.updateOrigin(ctx, name, change)
}

// updateOrigin applies a change that moves the origin's generations under the project's lock: the
// mirror's reset first (resetMirror), then the row's statements. Its commit is the engine's
// (livewire runs every mutation in a transaction of its own, which commits after this answers and
// may still roll back, as a batch's later call can make it), so nothing here knows the outcome:
// the project's generation note says unknown, and the next publication's locking read of the row,
// which waits for that commit, settles it (ProjectLocks.CheckGeneration).
func (s *ProjectService) updateOrigin(ctx context.Context, name string, change model.ProjectChange) (*model.Project, error) {
	current, err := s.projects.ByName(ctx, name)
	if err != nil {
		return nil, err
	}
	unlock, err := s.locks.Lock(ctx, current.ID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if current, err = s.projects.ByName(ctx, name); err != nil { // as it is under the lock
		return nil, err
	}
	changed, err := s.applied(change, *current)
	if err != nil {
		return nil, err
	}
	raised := changed.WithGenerations(*current)
	if raised.OriginURLGeneration != current.OriginURLGeneration {
		// The reset empties the mirror, wholly or, when it fails, in part, whatever the commit's
		// outcome (B110): a fetch brings it back, under the row's generations as the commit leaves
		// them, without waiting for a webhook.
		if s.fetches != nil {
			defer s.fetches.Request(current.ID)
		}
		if err := s.resetMirror(ctx, current.ID, raised.OriginURLGeneration); err != nil {
			return nil, fmt.Errorf("remove the former origin's mirror: %w", err)
		}
	}
	if s.trust != nil && raised.OriginGeneration != current.OriginGeneration {
		// The index goes in the change's own step, before the change takes effect for trust; it is
		// built again once the change is through, from the row as the commit leaves it (B114).
		s.trust.Drop(current.ID)
		defer s.trust.Rebuild(current.ID)
	}
	defer s.locks.Unknown(current.ID)
	return s.projects.UpdateWaitingAtMost(ctx, name, s.rowLockTimeout, func(locked model.Project) (model.Project, error) {
		changed, err := s.applied(change, locked)
		if err != nil {
			return changed, err
		}
		if now := changed.WithGenerations(locked); now.OriginGeneration != raised.OriginGeneration || now.OriginURLGeneration != raised.OriginURLGeneration {
			return changed, errOriginChangedMeanwhile
		}
		return changed, nil
	})
}

// resetMirror runs the mirror's reset on a context of its own: not the request's, whose end would
// cut a ref transaction mid-way, but bounded by mirrorResetBound and ended when the server stops
// leading (its shutdown included). Either end interrupts git, never kills it; a reset cut so
// leaves the change uncommitted, and the next mark compares the marker with the row.
func (s *ProjectService) resetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error {
	resetting, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.mirrorResetBound)
	defer cancel()
	fenced, release := s.leadership.FenceContext(resetting)
	defer release()
	return s.mirror.ResetMirror(fenced, project, urlGeneration)
}

// generationsMove says whether a change raises either of the origin's generations (B110).
func generationsMove(changed, current model.Project) bool {
	raised := changed.WithGenerations(current)
	return raised.OriginGeneration != current.OriginGeneration || raised.OriginURLGeneration != current.OriginURLGeneration
}

// applied is the change applied to base with its credential: sealed for the origin, or cleared
// with a change of the origin's scheme, host or port (B110). A credential's change raises the
// origin generation, so it goes the locked way (WithGenerations).
func (s *ProjectService) applied(change model.ProjectChange, base model.Project) (model.Project, error) {
	changed, err := change.Apply(base)
	if err != nil {
		return changed, err
	}
	return s.applyCredential(changed, base, change.Credential)
}

// applyCredential clears the credential of an origin whose scheme, host or port changed, so that it
// is only ever sent to the origin it was given for, and the webhook secrets with every change of the
// origin's URL, since they belong to the former repository's hook; it seals a new credential for
// the changed origin (B110).
func (s *ProjectService) applyCredential(changed, before model.Project, credential *model.OriginCredential) (model.Project, error) {
	now := time.Now()
	if model.CredentialOrigin(changed.OriginURL) != model.CredentialOrigin(before.OriginURL) {
		changed.Secrets = changed.Secrets.WithoutCredential(model.CredentialClearedOriginChange, now)
	}
	if !equalURL(changed.OriginURL, before.OriginURL) {
		changed.Secrets = changed.Secrets.WithoutWebhookSecrets()
	}
	if credential == nil {
		return changed, nil
	}
	if err := credential.Validate(); err != nil {
		return changed, err
	}
	if !changed.Mirrored() {
		return changed, &model.ValidationError{Fields: map[string]string{"originCredential": "only with an https origin"}} //nolint:gosec // G101: a rule, no credential
	}
	sealed, err := s.secrets.SealCredential(changed, *credential)
	if errors.Is(err, ErrSealingUnavailable) {
		return changed, &model.ValidationError{Fields: map[string]string{"originCredential": err.Error()}}
	}
	if err != nil {
		return changed, err
	}
	changed.Secrets.Credential, changed.Secrets.CredentialSetAt = &sealed, &now
	changed.Secrets.CredentialClearedAt, changed.Secrets.CredentialClearedReason = nil, nil
	return changed, nil
}

// WebhookSecret is a new webhook secret, shown once (B110).
type WebhookSecret struct {
	Project     *model.Project
	Secret      string
	FormerUntil *time.Time
}

// RotateWebhookSecret makes a new webhook secret for a mirrored project; the former one stays
// valid for 24 hours more (B110).
func (s *ProjectService) RotateWebhookSecret(ctx context.Context, name string) (*WebhookSecret, error) {
	wideevent.FromContext(ctx).String("project.name", name)
	var rotated *RotatedWebhookSecret
	updated, err := s.projects.Update(ctx, name, func(locked model.Project) (model.Project, error) {
		if !locked.Mirrored() {
			return locked, &model.ValidationError{Fields: map[string]string{"name": "a project with an https origin"}}
		}
		var err error
		if rotated, err = s.secrets.RotateWebhookSecret(locked, time.Now()); errors.Is(err, ErrSealingUnavailable) {
			return locked, &model.ValidationError{Fields: map[string]string{"name": err.Error()}}
		} else if err != nil {
			return locked, err
		}
		locked.Secrets = rotated.Secrets
		return locked, nil
	})
	if err != nil {
		return nil, err
	}
	return &WebhookSecret{Project: updated, Secret: rotated.Secret, FormerUntil: rotated.FormerUntil}, nil
}

// equalURL says whether two origin URLs are the same, both absent included.
func equalURL(left, right *string) bool {
	return (left == nil) == (right == nil) && (left == nil || *left == *right)
}
