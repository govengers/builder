package service_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// boundedHere is a leadingHang that hangs nothing: what it builds only holds every statement to lie
// in a bound, so a call that lost its bound fails the test that makes it.
func boundedHere(t *testing.T) leadingHang {
	t.Helper()
	return newLeadingHang(t, "", 0)
}

// The writing of a units run's log reads and writes the record only within bounds, through a lost
// part of the file and a file lost altogether.
func TestEveryCallOfAUnitsRunsLogLiesInABound(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "built\n", "green", 0)
	application := setup.application
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	written := boundedHere(t).unitLogs(t, application)
	add := func(name string) {
		unit, err := model.NewRunUnit(run, "example.com/shop/"+name, name).Decided(model.UnitDecision{
			Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: name + ".go:1: undefined: x",
		})
		require.NoError(t, err)
		require.NoError(t, setup.units.Insert(t.Context(), []model.RunUnit{unit}))
	}
	settle := func() {
		if err := written.Settle(t.Context(), setup.run); !service.Waits(err) {
			require.NoError(t, err)
		}
	}
	path := application.Execution.Logs.Path(setup.run)
	add("first")
	settle()
	require.NoError(t, os.Truncate(path, 3)) // counted bytes are lost
	add("second")
	settle()
	require.NoError(t, os.Remove(path)) // and the whole file
	_, err := application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)

	settle()

	require.Contains(t, setup.log(t), "example.com/shop/second")
	owed, err := logOwed(t.Context(), application, setup.run)
	require.NoError(t, err)
	require.False(t, owed, "settled")
}

// The followers and the closing part are queued with calls that lie in bounds.
func TestEveryCallThatQueuesMorePartsLiesInABound(t *testing.T) {
	t.Parallel()
	t.Run("the followers", func(t *testing.T) {
		t.Parallel()
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
		declared := buildsAndTests()
		declared[1].TargetSeconds = new(60) // its count of shards is chosen from the record
		_, commit := splitProject(t, application, append(declared, api.RecipePart{Name: "lint"})...)
		split, parts := queuedSplit(t, application, commit)
		keepFile(t, application, parts[0].ID, "sandbox/test")
		finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})

		require.NoError(t, boundedHere(t).parts(t, application, false).Settle(t.Context(), split))

		require.Greater(t, len(partsOfRun(t, application, split)), len(parts), "queued")
	})
	t.Run("the closing part", func(t *testing.T) {
		t.Parallel()
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
		_, commit := seededClosingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
		split, parts := queuedSplit(t, application, commit)
		for _, part := range parts {
			finishPart(t, application, part, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
		}

		require.NoError(t, boundedHere(t).parts(t, application, false).Settle(t.Context(), split))

		require.Contains(t, partsOfRun(t, application, split), "closing")
	})
}

// A read of the recovery that its bound cuts reads as a deadline: a failure read as a stop would
// count as permanent. The real bound, since a test's clock answers its own error.
func TestAReadOfTheRecoveryCutByItsBoundReadsAsADeadline(t *testing.T) {
	t.Parallel()
	for name, serverExecutes := range map[string]bool{"the list of the split runs due": false, "the list of the open runs": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			hang := func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			}
			remote := application.Execution.Remote
			runs, err := service.NewRunService(&service.RunServiceOptions{
				RunRepository: boundedHere(t).runs(t, application, hang), Pins: remote, Trees: remote,
				TreeBounds: model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1000000}, ServerExecutes: serverExecutes,
			})
			require.NoError(t, err)
			parts, err := service.NewPartsService(&service.PartsServiceOptions{
				RunService: runs, Remote: remote, Logs: application.Execution.Logs, Emitter: application.Events,
				WithTimeout: func(ctx context.Context, _ time.Duration) (context.Context, context.CancelFunc) {
					return database.BoundContext(ctx, 100*time.Millisecond)
				},
			})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), testapplication.AwaitDeadline/2)
			defer cancel()

			_, err = parts.Recover(ctx)

			require.NoError(t, ctx.Err(), "no bound cut the read")
			require.ErrorIs(t, err, context.DeadlineExceeded)
		})
	}
}
