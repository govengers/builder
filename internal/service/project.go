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
	locks    *ProjectLocks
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
}

// NewProjectService fails without the ProjectRepository, and with a Mirror but no Locks.
func NewProjectService(options *ProjectServiceOptions) (*ProjectService, error) {
	if options == nil || options.ProjectRepository == nil || options.Mirror != nil && options.Locks == nil {
		return nil, errors.New("project service: ProjectRepository is required, and Locks with a Mirror")
	}
	return &ProjectService{projects: options.ProjectRepository, mirror: options.Mirror, locks: options.Locks}, nil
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

// originChangeBound bounds the transaction of a change that moves the origin's generations, which
// holds the project's lock (B110: the commit within 5 s).
const originChangeBound = 5 * time.Second

// errGenerationsMoved is a change read without the project's lock whose row, once locked, moves
// the origin's generations: it is applied again under the lock.
var errGenerationsMoved = errors.New("the change moves the origin's generations")

// Update changes a project's settings; its name never changes. A change that moves the origin's
// generations (B110: its URL, default branch or protected patterns) runs under the project's lock
// within 5 s: a change of the URL empties the mirror and marks it with the new URL generation
// before it commits, so no fetch of the former origin publishes afterwards and a lost commit leaves
// an empty mirror, never the former origin's heads under the new settings; and the generation it
// committed is noted for the publications that wait for the lock. Every other change takes no lock.
func (s *ProjectService) Update(ctx context.Context, name string, change model.ProjectChange) (*model.Project, error) {
	wideevent.FromContext(ctx).String("project.name", name)
	if s.mirror == nil {
		return s.projects.Update(ctx, name, change.Apply)
	}
	updated, err := s.projects.Update(ctx, name, func(locked model.Project) (model.Project, error) {
		changed, err := change.Apply(locked)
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

// updateOrigin applies a change that moves the origin's generations under the project's lock.
func (s *ProjectService) updateOrigin(ctx context.Context, name string, change model.ProjectChange) (*model.Project, error) {
	current, err := s.projects.ByName(ctx, name)
	if err != nil {
		return nil, err
	}
	unlock := s.locks.Lock(current.ID)
	defer unlock()
	bounded, cancel := context.WithTimeout(ctx, originChangeBound)
	defer cancel()
	updated, err := s.projects.Update(bounded, name, func(locked model.Project) (model.Project, error) {
		changed, err := change.Apply(locked)
		if err != nil {
			return changed, err
		}
		if raised := changed.WithGenerations(locked); raised.OriginURLGeneration != locked.OriginURLGeneration {
			if err := s.mirror.ResetMirror(bounded, locked.ID, raised.OriginURLGeneration); err != nil {
				return changed, fmt.Errorf("remove the former origin's mirror: %w", err)
			}
		}
		return changed, nil
	})
	if err != nil {
		return nil, err
	}
	s.locks.Committed(updated.ID, updated.OriginGeneration)
	return updated, nil
}

// generationsMove says whether a change raises either of the origin's generations (B110).
func generationsMove(changed, current model.Project) bool {
	raised := changed.WithGenerations(current)
	return raised.OriginGeneration != current.OriginGeneration || raised.OriginURLGeneration != current.OriginURLGeneration
}
