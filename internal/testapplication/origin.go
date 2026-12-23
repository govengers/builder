package testapplication

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/origin"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// OriginOptions are a test application's fetches of origins (B112).
type OriginOptions struct {
	// Upstream reaches the origins: a test code host's client.
	Upstream *http.Client
	// Interval is the least time between a project's fetch starts, a millisecond when zero.
	Interval time.Duration
	// RetryLadder overrides when a failed fetch is tried again, nil for the server's.
	RetryLadder []time.Duration
	// MaximumBranches bounds one step's names, the fetcher's default when zero.
	MaximumBranches int
	// Unavailable is a server whose git cannot mirror (B111).
	Unavailable error
	// Ended is told every fetch's end before the runs that wait for it are.
	Ended func(project uuid.UUID, fetch service.OriginFetch)
	// Wrap steps between the intake and the origin service.
	Wrap func(origins service.CommitOrigins) service.CommitOrigins
}

// leadingWhile is the application's leadership as the origin service takes it.
type leadingWhile struct{ application *Application }

func (l leadingWhile) WhileLeading(ctx context.Context, work func(ctx context.Context) error) error {
	return l.application.whileLeading(ctx, work)
}

// newOrigins builds the origin service the intake waits on, nil without one. It wakes the
// dispatcher, which is built after it.
func (e *Execution) newOrigins(t *testing.T, application *Application, repositories *Repositories, options ExecutionOptions) service.CommitOrigins {
	t.Helper()
	if options.Origin == nil {
		return nil
	}
	relay, err := origin.NewRelay(&origin.Options{Upstream: options.Origin.Upstream})
	require.NoError(t, err)
	fetcher, err := service.NewMirrorFetcher(&service.MirrorFetcherOptions{Repositories: e.Remote, MaximumBranches: options.Origin.MaximumBranches})
	require.NoError(t, err)
	publisher, err := service.NewMirrorPublisher(&service.MirrorPublisherOptions{
		Repositories: e.Remote, Fence: repositories.Projects, Locks: service.NewProjectLocks(), Consolidations: repositories.Housekeeping,
		RepositoryMaximumBytes: 1 << 30,
	})
	require.NoError(t, err)
	interval := options.Origin.Interval
	if interval == 0 {
		interval = time.Millisecond
	}
	e.Origins, err = service.NewOriginService(&service.OriginServiceOptions{
		Projects: repositories.Projects, Repositories: e.Remote, Fetcher: fetcher, Publisher: publisher,
		Relay: func(ctx context.Context, target origin.Target) (service.RelaySession, error) {
			return relay.Open(ctx, target)
		},
		Leadership: leadingWhile{application}, Limits: model.NewFetchLimits(64), Interval: interval, AtOnce: 2,
		Room: service.NewRoomLedger(e.DataDirectory), RetryLadder: options.Origin.RetryLadder,
		Emitter: application.Events, Unavailable: options.Origin.Unavailable, Ended: options.Origin.Ended,
		Woken: func(runs []uuid.UUID) { e.Dispatcher.Woken(runs) },
	})
	require.NoError(t, err)
	if options.Origin.Wrap != nil {
		return options.Origin.Wrap(e.Origins)
	}
	return e.Origins
}

// runOrigins serves the fetches until the test ends; without a leader, which starts after the
// execution is built, it returns once the service takes requests.
func (e *Execution) runOrigins(t *testing.T, application *Application) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan struct{})
	go func() { defer close(done); _ = e.Origins.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		Receive(t, done, AwaitDeadline, "the origin service's end")
	})
	if e.Origins.Mirrors() != nil || application.Leader != nil {
		return
	}
	probe := uuid.New() // no project: its fetch fails at once, which tells that requests count
	require.Eventually(t, func() bool {
		e.Origins.Request(probe)
		return len(application.Events.Matching("project.id", probe.String())) > 0
	}, AwaitDeadline, 10*time.Millisecond, "the origin service leads")
}
