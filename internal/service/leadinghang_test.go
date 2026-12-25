package service_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// leadingHang is one hang of a call made while the server leads: within the turn-th bound that the
// function step asks for, the first call. Every other call has to lie in a bound too.
type leadingHang struct {
	clock *stepClock
	step  *hungStep
	calls boundCalls
}

func newLeadingHang(t *testing.T, step string, turn int) leadingHang {
	t.Helper()
	const read = 10 * time.Second
	clock := &stepClock{t: t, bounds: map[string]time.Duration{
		"reading": read, "step": read, "compare": read, "readMirrored": read, "ended": read, "page": read,
	}}
	hung := &hungStep{clock: clock, name: step, turn: turn, nth: 1}
	return leadingHang{clock: clock, step: hung, calls: boundCalls{t: t, clocked: true, step: hung}}
}

func (h leadingHang) statement(ctx context.Context) error { return h.calls.at(ctx, "a statement") }

// met requires the hang to have happened, to have cost its own bound only, and notes where.
func (h leadingHang) met(t *testing.T, places *hungPlaces) {
	t.Helper()
	require.True(t, h.step.met.Load(), "the step has no bound of its own, or its call does not lie in it")
	require.Equal(t, h.clock.bounds[h.step.name], h.clock.at(), "what the step took")
	places.note(h.step.place.Load())
}

func (h leadingHang) runs(t *testing.T, application *testapplication.Application, fault func(context.Context) error) *repository.RunRepository {
	t.Helper()
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: faultyPool(t, application, fault), Auditor: application.Audit})
	require.NoError(t, err)
	return runs
}

// parts is a PartsService whose statements may hang. The application's own services, which the
// test reads with, are not.
func (h leadingHang) parts(t *testing.T, application *testapplication.Application, serverExecutes bool) *service.PartsService {
	t.Helper()
	remote := application.Execution.Remote
	runs, err := service.NewRunService(&service.RunServiceOptions{
		RunRepository: h.runs(t, application, h.statement), Pins: remote, Trees: remote,
		TreeBounds: model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1000000}, ServerExecutes: serverExecutes,
	})
	require.NoError(t, err)
	parts, err := service.NewPartsService(&service.PartsServiceOptions{
		RunService: runs, Remote: remote, Logs: application.Execution.Logs, Emitter: application.Events, WithTimeout: h.clock.withTimeout,
	})
	require.NoError(t, err)
	return parts
}

func (h leadingHang) unitLogs(t *testing.T, application *testapplication.Application) *service.UnitLogService {
	t.Helper()
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: faultyPool(t, application, h.statement)})
	require.NoError(t, err)
	written, err := service.NewUnitLogService(&service.UnitLogServiceOptions{
		RunRepository: h.runs(t, application, h.statement), RunUnitRepository: units, Logs: application.Execution.Logs,
		Emitter: application.Events, WithTimeout: h.clock.withTimeout,
	})
	require.NoError(t, err)
	return written
}

func openParts(t *testing.T, application *testapplication.Application, split uuid.UUID) (open int) {
	t.Helper()
	for _, part := range partsOfRun(t, application, split) {
		if !part.State.Ended() {
			open++
		}
	}
	return open
}

// endedSplits are two cancelled split runs whose parts are still open.
func endedSplits(t *testing.T) (*testapplication.Application, []uuid.UUID) {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	var splits []uuid.UUID
	for range 2 {
		split, _ := queuedSplit(t, application, commit)
		_, err := application.Runs.Abort(t.Context(), split, "cancelled")
		require.NoError(t, err)
		splits = append(splits, split)
	}
	return application, splits
}

// movingSplit is a split run that moves files between its parts.
func movingSplit(t *testing.T) (*testapplication.Application, uuid.UUID) {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := seededClosingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	split, _ := queuedSplit(t, application, commit)
	return application, split
}

// hungMirror is a mirrored project's record and mirror, which may hang.
type hungMirror struct {
	calls    boundCalls
	project  model.Project
	answered atomic.Int32 // the reads of the step under test that answered after its hang
}

func (m *hungMirror) after() {
	if m.calls.step.met.Load() {
		m.answered.Add(1)
	}
}

func (m *hungMirror) MirroredIDsEachPageWithin(ctx context.Context, page repository.PageBound) ([]uuid.UUID, error) {
	ctx, cancel := page(ctx)
	defer cancel()
	return asked(ctx, m.calls, "MirroredIDs", func() ([]uuid.UUID, error) {
		m.after()
		return []uuid.UUID{m.project.ID}, nil
	})
}

func (m *hungMirror) ByID(ctx context.Context, _ uuid.UUID) (*model.Project, error) {
	return asked(ctx, m.calls, "ByID", func() (*model.Project, error) {
		m.after()
		project := m.project
		return &project, nil
	})
}

// The server's whole leading period waits for these, or a part of it: each call lies in a bound,
// one that hangs ends with it, and what is tried again then is done.
func TestAHungCallOfTheLeadingPeriodEndsWithItsOwnBound(t *testing.T) {
	t.Parallel()
	recovery := func(step string) func(t *testing.T, places *hungPlaces) {
		return func(t *testing.T, places *hungPlaces) {
			application, splits := endedSplits(t)
			hang := newLeadingHang(t, step, 1)
			merger := hang.parts(t, application, false)

			_, err := merger.Recover(t.Context())

			hang.met(t, places)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			_, err = merger.Recover(t.Context())
			require.NoError(t, err)
			for _, split := range splits {
				require.Zero(t, openParts(t, application, split))
			}
		}
	}
	rows := map[string]func(t *testing.T, places *hungPlaces){
		"the list of the split runs due": recovery("reading"),
		"a batch of them":                recovery("step"),
		"the cancel of one part, which holds up no other split run": func(t *testing.T, places *hungPlaces) {
			application, splits := endedSplits(t)
			hang := newLeadingHang(t, "step", 2)
			merger := hang.parts(t, application, false)

			_, err := merger.Recover(t.Context())

			hang.met(t, places)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.ElementsMatch(t, []int{0, 2}, []int{openParts(t, application, splits[0]), openParts(t, application, splits[1])})
			_, err = merger.Recover(t.Context())
			require.NoError(t, err)
			require.Zero(t, openParts(t, application, splits[0])+openParts(t, application, splits[1]))
		},
		"the end of a split run that moves files": func(t *testing.T, places *hungPlaces) {
			application, split := movingSplit(t)
			hang := newLeadingHang(t, "step", 1)
			merger := hang.parts(t, application, true)

			_, err := merger.Recover(t.Context())

			hang.met(t, places)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			_, err = merger.Recover(t.Context())
			require.NoError(t, err)
			require.Equal(t, model.SummaryMovesFiles, awaitEnd(t, application, split).Summary)
		},
		"a look at a split run": func(t *testing.T, places *hungPlaces) {
			application, split, parts := splitOfTwo(t)
			for _, part := range parts {
				finishPart(t, application, part, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
			}
			hang := newLeadingHang(t, "step", 1)

			var workers sync.WaitGroup
			hang.parts(t, application, false).Submit(t.Context(), split, workers.Go) // tries again itself
			workers.Wait()

			hang.met(t, places)
			require.Equal(t, model.VerdictGreen, awaitEnd(t, application, split).Verdict)
		},
		"a look at a units run's log": func(t *testing.T, places *hungPlaces) {
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			hang := newLeadingHang(t, "step", 1)
			written := hang.unitLogs(t, application)

			var workers sync.WaitGroup
			written.Submit(t.Context(), uuid.New(), workers.Go)
			workers.Wait()

			hang.met(t, places)
		},
		"the list of the owed logs": func(t *testing.T, places *hungPlaces) {
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			hang := newLeadingHang(t, "reading", 1)

			var workers sync.WaitGroup
			hang.unitLogs(t, application).Relist(t.Context(), workers.Go)
			workers.Wait()

			hang.met(t, places)
		},
	}
	for name, step := range map[string]string{"the origins' list of the mirrored projects": "reading", "the comparison of a project's origin": "compare"} {
		rows[name] = func(t *testing.T, places *hungPlaces) {
			hang := newLeadingHang(t, step, 1)
			mirror := &hungMirror{calls: hang.calls, project: model.Project{ID: uuid.New()}}
			newOriginHarnessWith(t, time.Hour, 1, func(options *service.OriginServiceOptions) {
				options.Projects, options.WithTimeout = mirror, hang.clock.withTimeout
				options.ChangeFeed = resyncingFeed{}
			})

			require.Eventually(t, func() bool { return mirror.answered.Load() > 0 }, testapplication.AwaitDeadline, 10*time.Millisecond, "not read again")

			hang.met(t, places)
		}
	}
	for name, step := range map[string]string{"the trust index's list of the mirrored projects": "reading", "the read of a project for its trust index": "readMirrored"} {
		rows[name] = func(t *testing.T, places *hungPlaces) {
			hang := newLeadingHang(t, step, 1)
			mirror := &hungMirror{calls: hang.calls, project: model.Project{
				ID: uuid.New(), OriginURL: new("https://example.com/a.git"), OriginGeneration: 1,
				OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
			}}
			trust, err := service.NewTrustService(&service.TrustServiceOptions{
				Locks: service.NewProjectLocks(), Walker: newMirrorGraph(), Projects: mirror, Leadership: &leadingOnce{}, Emitter: &testapplication.Events{},
				MaximumPerBranch: 10, MaximumPerProject: 10, RetryLadder: []time.Duration{10 * time.Millisecond}, WithTimeout: hang.clock.withTimeout,
			})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { defer close(done); _ = trust.Run(ctx) }()
			defer func() {
				cancel()
				testapplication.Receive(t, done, testapplication.AwaitDeadline, "the trust service's end")
			}()

			require.Eventually(t, func() bool { return mirror.answered.Load() > 0 }, testapplication.AwaitDeadline, 10*time.Millisecond, "not read again")

			hang.met(t, places)
		}
	}
	for name, step := range map[string]string{"the sweep's read of the ended logs": "ended", "the sweep's read of one page of logs": "page"} {
		rows[name] = func(t *testing.T, places *hungPlaces) {
			hang := newLeadingHang(t, step, 1)
			logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
			require.NoError(t, err)
			var answered atomic.Int32
			// a log that is not over, so the sweep asks for it by its id too
			open := []model.LogEnd{{ID: uuid.New(), Generation: 1}}
			read := func(ctx context.Context) ([]model.LogEnd, error) {
				return asked(ctx, hang.calls, "a read", func() ([]model.LogEnd, error) {
					if hang.step.met.Load() {
						answered.Add(1)
					}
					return open, nil
				})
			}
			ended, err := service.NewEndedLogs(func(ctx context.Context, _ []uuid.UUID) ([]model.LogEnd, error) { return read(ctx) }, logs)
			require.NoError(t, err)
			sweep := ended.Sweep(service.LogSweep{
				Ended:   func(ctx context.Context, _ time.Duration) ([]model.LogEnd, error) { return read(ctx) },
				Size:    func(string) (int64, bool, error) { return 0, false, nil },
				Named:   func(string, int64) {},
				Emitter: &testapplication.Events{}, WithTimeout: hang.clock.withTimeout,
			})
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { defer close(done); _ = sweep(ctx) }()
			defer func() {
				cancel()
				testapplication.Receive(t, done, testapplication.AwaitDeadline, "the sweep's end")
			}()

			require.Eventually(t, func() bool { return answered.Load() > 0 }, testapplication.AwaitDeadline, 10*time.Millisecond, "not read again")

			hang.met(t, places)
		}
	}
	places := &hungPlaces{}
	t.Cleanup(func() {
		places.requireAll(t, len(rows), "parts.go", "unitlog.go", "origin_feed.go", "trust.go", "logsweep.go")
	})
	for name, row := range rows {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			row(t, places)
		})
	}
}

// The bound of a write cuts its statements and never its commit: a split run of eight parts whose
// bounds end in every commit that changes a run is merged all the same. A deadline would cut each of
// these commits, whose outcome then is unknown, which pauses the leader.
func TestACommitSlowerThanItsBoundIsNotCut(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	var declared []api.RecipePart
	for _, name := range []string{"one", "two", "three", "four", "five", "six", "seven", "eight"} {
		declared = append(declared, api.RecipePart{Name: name})
	}
	_, revision := splitProject(t, application, declared...)
	split := queuedByItsPush(t, application, revision)
	for _, part := range partsOfRun(t, application, split) {
		finishPart(t, application, part, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	}
	var mutex sync.Mutex
	var cut func() // ends the bound handed out last, the one the commit in hand began in
	merger, err := service.NewPartsService(&service.PartsServiceOptions{
		RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events,
		WithTimeout: func(ctx context.Context, _ time.Duration) (context.Context, context.CancelFunc) {
			bounded, cancel := database.BoundContext(ctx, time.Hour)
			_, deadlined := bounded.Deadline()
			assert.False(t, deadlined, "a commit would take it for its own")
			done := make(chan struct{})
			mutex.Lock()
			defer mutex.Unlock()
			cut = sync.OnceFunc(func() { close(done) })
			return outOfTime{bounded, done}, cancel
		},
	})
	require.NoError(t, err)

	held, err := boundEndsInCommit(t, application.Pool, "runs", func() {
		mutex.Lock()
		defer mutex.Unlock()
		cut()
	}, func() error { return merger.Settle(t.Context(), split) })

	require.NoError(t, err)
	require.Positive(t, held, "bounds ended in its commits")

	require.Equal(t, model.VerdictGreen, awaitEnd(t, application, split).Verdict)
}
