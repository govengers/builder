package leadership_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/testapplication"
)

// Telling may block: a server that gives its leadership up stops confirming it before it says so, so a
// standby ends its lock session and takes over (B162).
func TestAStandbyTakesOverThoughTheTellingBlocks(t *testing.T) {
	for event, hooks := range map[string]leadership.Hooks{
		"leadership.lost":      {},
		"leadership.establish": {Establish: func(context.Context) error { return errors.New("the start's work fails") }},
	} {
		t.Run(event, func(t *testing.T) {
			t.Parallel()
			url, installation, timing := postgres.Database(t), uuid.New(), quick()
			timing.Still, timing.Poll = 600*time.Millisecond, 40*time.Millisecond
			former := newStandbyWith(t, url, installation, timing, func(options *leadership.Options) { options.Wait = nil })
			require.NoError(t, former.Acquire(t.Context()))
			successor := newStandby(t, url, installation, timing)
			acquired := waiting(t, successor)
			require.Eventually(t, func() bool { return successor.CouldLead() == nil }, leaderEvent, 20*time.Millisecond)
			blocked, release := make(chan struct{}, 1), make(chan struct{})
			former.events.OnEmit(func(fields map[string]any) {
				if fields["name"] == event {
					select {
					case blocked <- struct{}{}:
					default:
					}
					<-release
				}
			})
			ctx, stop := context.WithCancel(t.Context())
			var running sync.WaitGroup
			running.Go(func() {
				if err := former.Run(ctx, hooks); err != nil {
					assert.ErrorIs(t, err, leadership.ErrDeposed)
				}
			})
			running.Go(func() {
				if event == "leadership.lost" && former.Await(ctx) == nil {
					former.Depose(errors.New("another server leads"))
				}
			})
			t.Cleanup(func() {
				close(release)
				stop()
				running.Wait()
				former.Close()
			})
			testapplication.Receive(t, blocked, leaderEvent, "the event that blocks")

			require.NoError(t, testapplication.Receive(t, acquired, leaderEvent, "the standby's takeover"))
		})
	}
}
