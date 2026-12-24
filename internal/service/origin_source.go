package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// Fetched is a new leader's source for a mirrored project's objects (B166): it answers once a fetch
// of the project's present origin, begun in this leading period, has succeeded. Every period's
// start asks for one and the retries follow (B112), so it asks for none itself. A project without a
// mirror has nothing to bring. It fails when ctx ends first.
func (s *OriginService) Fetched(ctx context.Context, id uuid.UUID) error {
	project, err := s.projects.ByID(ctx, id)
	switch {
	case errors.Is(err, model.ErrNotFound):
		return nil
	case err != nil:
		return fmt.Errorf("the origin as a source: %w", err)
	case !project.Mirrored() || project.DefaultBranch == nil:
		return nil
	case !s.mirrors():
		return s.unavailable // the origin may well have it: no run is lost on this answer
	}
	for {
		fetched, ended := s.fetchedAt(id, project.OriginGeneration)
		if fetched {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no fetch of the origin has succeeded in this leading period: %w", ctx.Err())
		case <-ended:
		}
	}
}

// fetchedAt says whether this leading period has fetched the project's origin of that generation,
// and answers what closes as the next fetch of any project ends.
func (s *OriginService) fetchedAt(project uuid.UUID, generation int64) (fetched bool, ended <-chan struct{}) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	state, found := s.states[project]
	return s.isLeading() && found && state.fetched != nil && *state.fetched == generation, s.ends
}
