package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/query"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// ProjectService runs the projects and their recipes. Who may change them is the registry's
// static check (admin); every key reads them.
type ProjectService struct {
	projects          *repository.ProjectRepository
	mirror            originChanges
	locks             *ProjectLocks
	shutdown          context.Context //nolint:containedctx // the server's life, which ends a mirror's reset
	originChangeBound time.Duration
	mirrorResetBound  time.Duration
	fetches           fetchRequests
}

// fetchRequests ask for a fetch of a project's origin (OriginService).
type fetchRequests interface {
	Request(project uuid.UUID)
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
	// Shutdown is the server's life, required with Mirror: a mirror's reset does not end with the
	// request that asked for it, but ends at the server's shutdown.
	Shutdown context.Context //nolint:containedctx // the server's life
	// OriginChangeBound bounds the commit of a change that moves the origin's generations; 0 is
	// B110's 5 s.
	OriginChangeBound time.Duration
	// MirrorResetBound bounds a mirror's reset; 0 is two minutes.
	MirrorResetBound time.Duration
	// Fetches take the admin's fetchOrigin (B112 (3)). A project created with a mirrored origin and
	// a change of its origin generation reach the origin service through the change feed, after
	// their commits (B112 (4)).
	Fetches fetchRequests
}

// NewProjectService fails without the ProjectRepository, and with a Mirror but no Locks.
func NewProjectService(options *ProjectServiceOptions) (*ProjectService, error) {
	if options == nil || options.ProjectRepository == nil || options.Mirror != nil && (options.Locks == nil || options.Shutdown == nil) {
		return nil, errors.New("project service: ProjectRepository is required, and Locks and Shutdown with a Mirror")
	}
	return &ProjectService{
		projects: options.ProjectRepository, mirror: options.Mirror, locks: options.Locks, shutdown: options.Shutdown,
		originChangeBound: cmp.Or(options.OriginChangeBound, defaultOriginChangeBound),
		mirrorResetBound:  cmp.Or(options.MirrorResetBound, defaultMirrorResetBound),
		fetches:           options.Fetches,
	}, nil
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

// defaultOriginChangeBound bounds the transaction of a change that moves the origin's
// generations, which holds the project's lock (B110: the commit within 5 s).
const defaultOriginChangeBound = 5 * time.Second

// defaultMirrorResetBound bounds a mirror's reset, which holds the project's lock. A reset is one
// ref transaction over every mirror branch: at the mirror's bound of 20 000 branches (both steps'
// ORIGIN_MAXIMUM_BRANCHES) it took 7.6 s through the service and up to 17 s on a loaded machine;
// two minutes leaves seven times that, and ends a git that hangs on a stalled disk.
const defaultMirrorResetBound = 2 * time.Minute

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
// empty mirror, never the former origin's heads under the new settings; the commit is bounded to
// 5 s; and the generation it left is noted for the publications that wait for the lock. Every
// other change takes no lock.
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

// updateOrigin applies a change that moves the origin's generations under the project's lock: the
// mirror's reset first (resetMirror), then the row's transaction within the bound, then the
// generation the commit left is noted; without an answer, the row is read again with a lock to
// settle it (settleGeneration).
func (s *ProjectService) updateOrigin(ctx context.Context, name string, change model.ProjectChange) (*model.Project, error) {
	current, err := s.projects.ByName(ctx, name)
	if err != nil {
		return nil, err
	}
	unlock := s.locks.Lock(current.ID)
	defer unlock()
	if current, err = s.projects.ByName(ctx, name); err != nil { // as it is under the lock
		return nil, err
	}
	changed, err := change.Apply(*current)
	if err != nil {
		return nil, err
	}
	raised := changed.WithGenerations(*current)
	if raised.OriginURLGeneration != current.OriginURLGeneration {
		if err := s.resetMirror(ctx, current.ID, raised.OriginURLGeneration); err != nil {
			return nil, fmt.Errorf("remove the former origin's mirror: %w", err)
		}
	}
	bounded, cancel := context.WithTimeout(ctx, s.originChangeBound)
	defer cancel()
	updated, err := s.projects.Update(bounded, name, func(locked model.Project) (model.Project, error) {
		changed, err := change.Apply(locked)
		if err != nil {
			return changed, err
		}
		if now := changed.WithGenerations(locked); now.OriginGeneration != raised.OriginGeneration || now.OriginURLGeneration != raised.OriginURLGeneration {
			return changed, errOriginChangedMeanwhile
		}
		return changed, nil
	})
	if postgresadapter.TransactionFrom(ctx) != nil {
		// The engine's transaction (a livewire mutation or batch) commits after this returns, and
		// may still roll back: nothing here knows the outcome, and a read inside that transaction
		// would only see its own writes. The note says unknown; the next publication's locking read
		// waits for the engine's commit and settles it. The bound above then bounds the
		// statements, not the commit.
		s.locks.Unknown(current.ID)
		if err != nil {
			return nil, err
		}
		return updated, nil
	}
	if err != nil {
		s.settleGeneration(ctx, current.ID)
		return nil, err
	}
	s.locks.Committed(updated.ID, updated.OriginGeneration)
	return updated, nil
}

// resetMirror runs the mirror's reset on a context of its own: not the request's, whose end would
// cut a ref transaction mid-way (B110 bounds the commit, not the reset), but bounded by
// mirrorResetBound and ended at the server's shutdown. Either end interrupts git, never kills it;
// a reset cut so leaves the change uncommitted, and the next mark compares the marker with the row.
func (s *ProjectService) resetMirror(ctx context.Context, project uuid.UUID, urlGeneration int64) error {
	resetting, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.mirrorResetBound)
	defer cancel()
	stop := context.AfterFunc(s.shutdown, cancel)
	defer stop()
	return s.mirror.ResetMirror(resetting, project, urlGeneration)
}

// settleGeneration reads the row again with a lock after a change whose answer did not come,
// within the bound: the read waits for the change's transaction to end, so it answers what the
// commit left, and that generation is noted. When the read fails too, the note says the outcome is
// unknown, and the next publication settles it with a locking read of its own.
func (s *ProjectService) settleGeneration(ctx context.Context, project uuid.UUID) {
	reading, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.originChangeBound)
	defer cancel()
	generation, err := s.projects.SettledOriginGeneration(reading, project)
	if err != nil {
		s.locks.Unknown(project)
		return
	}
	s.locks.Committed(project, generation)
}

// generationsMove says whether a change raises either of the origin's generations (B110).
func generationsMove(changed, current model.Project) bool {
	raised := changed.WithGenerations(current)
	return raised.OriginGeneration != current.OriginGeneration || raised.OriginURLGeneration != current.OriginURLGeneration
}
