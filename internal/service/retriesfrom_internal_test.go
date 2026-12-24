package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/repository"
)

// Without standbys the hour of a takeover's retries counts from the deadline or the server's
// start, however late the leading period began; with standbys from that period at the earliest.
func TestTheHourOfRetriesStartsWithTheLeadingPeriodOnlyWithStandbys(t *testing.T) {
	t.Parallel()
	due := time.Date(2026, time.January, 2, 3, 0, 0, 0, time.UTC)
	started, led := due.Add(time.Minute), due.Add(2*time.Hour)
	dispatcher := &Dispatcher{intake: &IntakeService{}, createdAt: started, ledAt: led}

	require.Equal(t, started, dispatcher.retriesFrom(due))

	dispatcher.intake = &IntakeService{record: &repository.RunRepository{}}
	require.Equal(t, led, dispatcher.retriesFrom(due))
}
