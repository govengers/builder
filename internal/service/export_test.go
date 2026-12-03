package service

import (
	"context"

	"github.com/google/uuid"
)

// Admit holds the admission of a run's pushes, as a push does, for tests outside the package.
func (s *IntakeService) Admit(ctx context.Context, run uuid.UUID) (func(), error) {
	return s.admit(ctx, run, true)
}
