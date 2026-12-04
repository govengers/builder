package service

import (
	"context"
	"errors"
	"fmt"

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
	// Fetches are told of a project created with a mirrored origin and of a change of its origin
	// generation (B112 (4)), and take the admin's fetchOrigin.
	Fetches fetchRequests
}

// NewProjectService fails without the ProjectRepository.
func NewProjectService(options *ProjectServiceOptions) (*ProjectService, error) {
	if options == nil || options.ProjectRepository == nil {
		return nil, errors.New("project service: ProjectRepository is required")
	}
	return &ProjectService{projects: options.ProjectRepository, mirror: options.Mirror, fetches: options.Fetches}, nil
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

// requestFetch asks for a fetch of a project whose origin is mirrored.
func (s *ProjectService) requestFetch(project *model.Project) {
	if s.fetches != nil && project.Mirrored() && project.DefaultBranch != nil {
		s.fetches.Request(project.ID)
	}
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
	created, err := s.projects.Create(ctx, project)
	if err != nil {
		return nil, err
	}
	s.requestFetch(created)
	return created, nil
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
	updated, err := s.update(ctx, current, name, change)
	if err != nil {
		return nil, err
	}
	if updated.OriginGeneration != current.OriginGeneration {
		s.requestFetch(updated)
	}
	return updated, nil
}

// update writes the change, resetting the mirror when the origin's URL changes.
func (s *ProjectService) update(ctx context.Context, current *model.Project, name string, change model.ProjectChange) (*model.Project, error) {
	if s.mirror == nil {
		return s.projects.Update(ctx, name, change.Apply)
	}
	release := s.mirror.Hold(current.ID)
	defer release()
	return s.projects.Update(ctx, name, func(locked model.Project) (model.Project, error) {
		changed, err := change.Apply(locked)
		if err != nil {
			return changed, err
		}
		if raised := changed.WithGenerations(locked); raised.OriginURLGeneration != locked.OriginURLGeneration {
			if err := s.mirror.ResetMirror(ctx, locked.ID, raised.OriginURLGeneration); err != nil {
				return changed, fmt.Errorf("remove the former origin's mirror: %w", err)
			}
		}
		return changed, nil
	})
}
