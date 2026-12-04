package service

import (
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
	projects *repository.ProjectRepository
	mirror   originChanges
	fetches  fetchRequests
	secrets  *OriginSecrets
}

// fetchRequests ask for a fetch of a project's origin (OriginService).
type fetchRequests interface {
	Request(project uuid.UUID)
}

// originChanges remove the former origin's mirror when a project's origin changes (B110): under
// the project's admission boundary, before the change commits (MirrorPublisher).
type originChanges interface {
	Hold(project uuid.UUID) (release func())
	ResetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error
}

// ProjectServiceOptions are the dependencies of a ProjectService.
type ProjectServiceOptions struct {
	ProjectRepository *repository.ProjectRepository // required
	// Mirror is the origin mirror's publisher; without it a change of the origin leaves the mirror
	// to the next fetch's mark (B111).
	Mirror originChanges
	// Fetches take the admin's fetchOrigin (B112 (3)). A project created with a mirrored origin and
	// a change of its origin generation reach the origin service through the change feed, after
	// their commits (B112 (4)).
	Fetches fetchRequests
	// Secrets seal the origin's credential and webhook secret; without SEAL_KEYS they refuse both.
	Secrets *OriginSecrets
}

// NewProjectService fails without the ProjectRepository.
func NewProjectService(options *ProjectServiceOptions) (*ProjectService, error) {
	if options == nil || options.ProjectRepository == nil {
		return nil, errors.New("project service: ProjectRepository is required")
	}
	secrets := options.Secrets
	if secrets == nil {
		secrets = NewOriginSecrets(nil)
	}
	return &ProjectService{projects: options.ProjectRepository, mirror: options.Mirror, fetches: options.Fetches, secrets: secrets}, nil
}

// FetchOrigin asks for a fetch of the project's origin now (B112 (3)); a project without a
// mirrored origin is model.ErrInvalid.
func (s *ProjectService) FetchOrigin(ctx context.Context, name string) (*model.Project, error) {
	wideevent.FromContext(ctx).String("project.name", name)
	project, err := s.projects.ByName(ctx, name)
	if err != nil {
		return nil, err
	}
	if !project.Mirrored() || project.DefaultBranch == nil || s.fetches == nil {
		return nil, &model.ValidationError{Fields: map[string]string{"name": "a project whose https origin has its default branch"}}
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
	if err := project.Validate(); err != nil {
		return nil, err
	}
	return s.projects.Create(ctx, project)
}

// Update changes a project's settings; its name never changes. A change of the origin's URL
// empties the mirror and marks it with the new URL generation before it commits, under the
// project's admission boundary (B110), so no fetch of the former origin publishes afterwards and
// a lost commit leaves an empty mirror, never the former origin's heads under the new settings.
func (s *ProjectService) Update(ctx context.Context, name string, change model.ProjectChange) (*model.Project, error) {
	wideevent.FromContext(ctx).String("project.name", name)
	current, err := s.projects.ByName(ctx, name)
	if err != nil {
		return nil, err
	}
	return s.update(ctx, current, name, change)
}

// update writes the change: the credential sealed for the origin or cleared with a change of the
// origin's scheme, host or port, and the mirror reset when the origin's URL changes.
func (s *ProjectService) update(ctx context.Context, current *model.Project, name string, change model.ProjectChange) (*model.Project, error) {
	if s.mirror != nil {
		release := s.mirror.Hold(current.ID)
		defer release()
	}
	return s.projects.Update(ctx, name, func(locked model.Project) (model.Project, error) {
		changed, err := change.Apply(locked)
		if err != nil {
			return changed, err
		}
		if changed, err = s.applyCredential(changed, locked, change.Credential); err != nil {
			return changed, err
		}
		if raised := changed.WithGenerations(locked); s.mirror != nil && raised.OriginURLGeneration != locked.OriginURLGeneration {
			if err := s.mirror.ResetMirror(ctx, locked.ID, raised.OriginURLGeneration); err != nil {
				return changed, fmt.Errorf("remove the former origin's mirror: %w", err)
			}
		}
		return changed, nil
	})
}

// applyCredential clears a credential whose origin's scheme, host or port changed, so that it is
// only ever sent to the origin it was given for, and seals a new one for the changed origin (B110).
func (s *ProjectService) applyCredential(changed, before model.Project, credential *model.OriginCredential) (model.Project, error) {
	now := time.Now()
	if model.CredentialOrigin(changed.OriginURL) != model.CredentialOrigin(before.OriginURL) {
		changed.Secrets = changed.Secrets.WithoutCredential(model.CredentialClearedOriginChange, now)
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
