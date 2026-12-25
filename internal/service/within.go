package service

import (
	"context"
	"time"

	"github.com/govengers/builder/internal/database"
)

// boundedBy is database.BoundContext, which a test replaces by its own clock. It carries no
// deadline, so a commit that begins late in a bound keeps its own time.
type boundedBy = func(context.Context, time.Duration) (context.Context, context.CancelFunc)

func boundedByDefault(given boundedBy) boundedBy {
	if given == nil {
		return database.BoundContext
	}
	return given
}
