package service

import (
	"context"
	"errors"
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

// cutBy is err with the bound that cut its call, of which a cancelled context says nothing.
func cutBy(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		return errors.Join(context.DeadlineExceeded, err)
	}
	return err
}
