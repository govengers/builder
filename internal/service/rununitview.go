package service

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// unitsShown bounds the attempts one read of a run's units answers. They are ordered with what
// failed first, and the counts say how many there are.
const unitsShown = 200

// RunUnitViewService reads a run's units as a person follows them (design B122 to B128).
type RunUnitViewService struct {
	runs  *repository.RunRepository
	units *repository.RunUnitRepository
}

// RunUnitViewServiceOptions are its dependencies; both are required.
type RunUnitViewServiceOptions struct {
	RunRepository     *repository.RunRepository
	RunUnitRepository *repository.RunUnitRepository
}

// NewRunUnitViewService fails without a dependency.
func NewRunUnitViewService(options *RunUnitViewServiceOptions) (*RunUnitViewService, error) {
	if options == nil || options.RunRepository == nil || options.RunUnitRepository == nil {
		return nil, errors.New("service: RunUnitViewServiceOptions needs the RunRepository and the RunUnitRepository")
	}
	return &RunUnitViewService{runs: options.RunRepository, units: options.RunUnitRepository}, nil
}

// Units answers the first unit attempts of run, none for a run without units, and
// model.ErrNotFound for an unknown one.
func (s *RunUnitViewService) Units(ctx context.Context, run uuid.UUID) ([]model.RunUnitView, error) {
	if _, err := s.runs.ByID(ctx, run); err != nil {
		return nil, err
	}
	return s.units.Page(ctx, run, 0, unitsShown)
}

// Counts counts all of run's unit attempts, model.ErrNotFound for an unknown run.
func (s *RunUnitViewService) Counts(ctx context.Context, run uuid.UUID) (model.RunUnitCounts, error) {
	if _, err := s.runs.ByID(ctx, run); err != nil {
		return model.RunUnitCounts{}, err
	}
	return s.units.Counts(ctx, run)
}

// Find is the attempt of run's unit that name names, the newest one for attempt 0
// (RunUnitRepository.Find).
func (s *RunUnitViewService) Find(ctx context.Context, run uuid.UUID, name string, attempt int) (*model.FoundRunUnit, error) {
	return s.units.Find(ctx, run, name, attempt)
}
