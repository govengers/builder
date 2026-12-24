package service

import (
	"context"
	"time"
)

// boundedBy is context.WithTimeout, which a test replaces by its own clock.
type boundedBy = func(context.Context, time.Duration) (context.Context, context.CancelFunc)

func boundedByDefault(given boundedBy) boundedBy {
	if given == nil {
		return context.WithTimeout
	}
	return given
}

// settleBound bounds one look at one split run, and one at one run's log: what one of them leaves
// undone when it is cut, the next takes up.
const settleBound = time.Minute
