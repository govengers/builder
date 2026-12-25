package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// A try that a bound cut is reported as out of time: whoever takes the report drops a cancel,
// which is the leadership's end. The bounds are the ones a catch-up takes for itself, the one of
// the step that hangs shortened; a clock of a test's own answers as it likes.
func TestATryABoundCutIsReportedAsOutOfTime(t *testing.T) {
	t.Parallel()
	for _, hung := range []string{"the record", "a source"} {
		t.Run(hung, func(t *testing.T) {
			t.Parallel()
			kept := newKeeping(t, testapplication.ExecutionOptions{}, 0)
			kept.caller.Write("main.go", "package main\n")
			kept.push(t, kept.snapshot(t, ""))
			kept.loseRepository(t)
			options := &service.CatchUpOptions{
				Record: withoutPushes{kept.record}, Remote: kept.application.Execution.Remote, RunService: kept.application.Runs,
				Sources: []func(context.Context, uuid.UUID) error{func(ctx context.Context, _ uuid.UUID) error {
					<-ctx.Done()
					return ctx.Err()
				}},
				SourceBound: time.Second,
			}
			if hung == "the record" {
				options.Sources = nil
				// The load's bound is no option: it alone is 30 s once the others are a minute.
				options.ProofBound, options.SourceBound = time.Minute, time.Minute
				options.WithTimeout = func(ctx context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
					if bound == 30*time.Second {
						bound = 2 * time.Second
					}
					return database.BoundContext(ctx, bound)
				}
				transaction, err := kept.application.Pool.Begin(t.Context())
				require.NoError(t, err)
				t.Cleanup(func() { _ = transaction.Rollback(context.WithoutCancel(t.Context())) })
				_, err = transaction.Exec(t.Context(), "LOCK TABLE runs IN ACCESS EXCLUSIVE MODE")
				require.NoError(t, err)
			}
			caughtUp, err := service.NewCatchUp(options)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			reports := make(chan error, 100)
			done := make(chan struct{})
			go func() {
				defer close(done)
				caughtUp.Run(ctx, func(err error) {
					select {
					case reports <- err:
					default:
					}
				})
			}()

			reported := testapplication.Receive(t, reports, testapplication.AwaitDeadline, "reports")
			cancel()
			<-done

			require.ErrorIs(t, reported, context.DeadlineExceeded)
			require.NotErrorIs(t, reported, context.Canceled)
		})
	}
}
