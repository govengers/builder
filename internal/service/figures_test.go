package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// figureClock is the figures' clock: noon in Berlin, the zone the figures count days in.
var (
	berlin, _   = time.LoadLocation("Europe/Berlin")
	figureClock = time.Date(2026, 12, 3, 12, 0, 0, 0, berlin)
)

// newFigures is a figures service whose clock stands at now.
func newFigures(t *testing.T, now time.Time) *service.FiguresService {
	t.Helper()
	return newFiguresOn(t, func() time.Time { return now })
}

// movingFigureClock is a clock that starts at figureClock, noon, and moves on with the host's: a
// test that waits for its deadlines in real time sees no midnight (Europe/Berlin's is 23:00 UTC,
// whose next-day deadline would cut every wait the test expects).
func movingFigureClock() func() time.Time {
	started := time.Now()
	return func() time.Time { return figureClock.Add(time.Since(started)) }
}

// newFiguresOn is a figures service on the clock.
func newFiguresOn(t *testing.T, clock func() time.Time) *service.FiguresService {
	t.Helper()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	figures, err := service.NewFiguresService(&service.FiguresServiceOptions{
		RunRepository: repositories.Runs, Emitter: &testapplication.Events{}, TimeZone: berlin,
		Slots: func() (int, int) { return 1, 4 }, Now: clock,
	})
	require.NoError(t, err)
	return figures
}

// figureRun is a run of the project in the state, requested minutes before the clock.
func figureRun(project string, state model.RunState, requestedMinutesAgo int) model.Run {
	requested := figureClock.Add(-time.Duration(requestedMinutesAgo) * time.Minute)
	return model.Run{ID: uuid.New(), Project: project, State: state, CreatedAt: requested}
}

func finishedRun(project string, verdict model.Verdict, requestedMinutesAgo, tookMinutes int) model.Run {
	run := figureRun(project, model.RunStateFinished, requestedMinutesAgo)
	run.Verdict, run.FinishedAt = verdict, new(run.CreatedAt.Add(time.Duration(tookMinutes)*time.Minute))
	return run
}

func TestFiguresCountTheRuns(t *testing.T) {
	t.Parallel()
	figures := newFigures(t, figureClock)
	waited := figureRun("builder", model.RunStateRunning, 30)
	waited.QueuedAt, waited.Stages.SlotGranted = new(figureClock.Add(-20*time.Minute)), new(figureClock.Add(-18*time.Minute))
	yesterday := finishedRun("builder", model.VerdictGreen, 13*60, 1) // finished 11:59 yesterday, Berlin
	figures.Observe(t.Context(), []model.Run{
		figureRun("builder", model.RunStateWaiting, 1), figureRun("builder", model.RunStateQueued, 2), waited,
		finishedRun("builder", model.VerdictGreen, 60, 2), finishedRun("builder", model.VerdictGreen, 50, 4),
		finishedRun("builder", model.VerdictRed, 40, 6), finishedRun("other", model.VerdictErrored, 30, 10),
		figureRun("other", model.RunStateCancelled, 5), yesterday,
	})

	all := figures.Snapshot("")
	require.Equal(t, model.RunFigures{
		Waiting: 1, Queued: 1, Running: 1, Green: 2, Red: 1, Errored: 1,
		TimeToVerdictMedian: new(4 * time.Minute), TimeToVerdictPercentile90: new(10 * time.Minute), QueueWaitMedian: new(2 * time.Minute),
		SlotsInUse: 1, SlotsTotal: 4, Day: "2026-12-03", TimeZone: "Europe/Berlin",
	}, all, "today is the day in the configured zone; yesterday's run counts no more")

	builder := figures.Snapshot("builder")
	require.Equal(t, 2, builder.Green)
	require.Zero(t, builder.Errored, "the other project's runs stay out of a project's figures")
	require.Equal(t, 4*time.Minute, *builder.TimeToVerdictMedian)
}

func TestFiguresNeverCountARunTwiceNorTakeItBack(t *testing.T) {
	t.Parallel()
	figures := newFigures(t, figureClock)
	run := figureRun("builder", model.RunStateRunning, 1)
	figures.Observe(t.Context(), []model.Run{run})
	stale := run
	stale.State = model.RunStateQueued
	figures.Observe(t.Context(), []model.Run{stale})
	snapshot := figures.Snapshot("")
	require.Equal(t, 1, snapshot.Running, "a read of a state the run already left is ignored (B62)")
	require.Zero(t, snapshot.Queued)

	finished := run
	finished.State, finished.Verdict, finished.FinishedAt = model.RunStateFinished, model.VerdictRed, new(figureClock)
	figures.Observe(t.Context(), []model.Run{finished})
	snapshot = figures.Snapshot("")
	require.Zero(t, snapshot.Running)
	require.Equal(t, 1, snapshot.Red, "the run moved, it is counted once")
}

func TestFiguresAnnounceEveryChangeOnTheEnginesFeed(t *testing.T) {
	t.Parallel()
	figures := newFigures(t, figureClock)
	changes := make(chan livewire.Change, 4)
	inner := &blockingFeed{started: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ran := make(chan error, 1)
	go func() {
		ran <- figures.Feed(inner).Run(ctx, func(change livewire.Change) { changes <- change }, func() {})
	}()
	testapplication.Receive(t, inner.started, testapplication.AwaitDeadline, "inner.started")
	figures.Observe(t.Context(), []model.Run{figureRun("builder", model.RunStateWaiting, 1), figureRun("builder", model.RunStateQueued, 1)})
	require.Equal(t, livewire.Change{Table: service.FiguresTable, Operation: livewire.ChangeUpdate}, testapplication.Receive(t, changes, testapplication.AwaitDeadline, "changes"), "one change per batch")
	require.Empty(t, changes)
	cancel()
	require.ErrorIs(t, testapplication.Receive(t, ran, testapplication.AwaitDeadline, "ran"), context.Canceled)
}

func TestFiguresMoveWhenAQueueWaitLeavesTheHour(t *testing.T) {
	t.Parallel()
	clock := movingFigureClock()
	figures := newFiguresOn(t, clock)
	changes := make(chan livewire.Change, 4)
	inner := &blockingFeed{started: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = figures.Feed(inner).Run(ctx, func(change livewire.Change) { changes <- change }, func() {})
	}()
	testapplication.Receive(t, inner.started, testapplication.AwaitDeadline, "inner.started")
	ran := make(chan error, 1)
	go func() { ran <- figures.Run(ctx) }() // waiting for midnight: the observed wait must move its deadline
	now := clock()
	waited := model.Run{ID: uuid.New(), Project: "builder", State: model.RunStateRunning, CreatedAt: now.Add(-time.Hour)}
	waited.QueuedAt = new(now.Add(-time.Hour))
	waited.Stages.SlotGranted = new(now.Add(-time.Hour + time.Second)) // leaves the hour in a second
	figures.Observe(t.Context(), []model.Run{waited})
	testapplication.Receive(t, changes, testapplication.AwaitDeadline, "changes") // the observation's own
	require.Equal(t, time.Second, *figures.Snapshot("").QueueWaitMedian)
	require.Equal(t, service.FiguresTable, testapplication.Receive(t, changes, testapplication.AwaitDeadline, "changes").Table, "the deadline of the wait's leaving announces the figures, no change of the record needed")
	require.Nil(t, figures.Snapshot("").QueueWaitMedian, "the wait left the last hour")
	cancel()
	require.NoError(t, testapplication.Receive(t, ran, testapplication.AwaitDeadline, "ran"))
}

func TestFiguresAreRebuiltFromTheRecord(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	keys, err := service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	projects, err := service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects})
	require.NoError(t, err)
	runs, err := service.NewRunService(&service.RunServiceOptions{RunRepository: repositories.Runs, Pins: pinsNothing{}, Trees: unusedTrees{}, TreeBounds: testBounds})
	require.NoError(t, err)
	admin := (&services{keys: keys}).acting(t, model.RoleAdmin)
	_, err = projects.Create(admin, model.NewProject{Name: "builder", Image: "sandbox:1", Recipes: []model.Recipe{
		{Name: "check", Command: []string{"true"}, Timeout: time.Minute, Kind: model.RecipeKindCheck},
	}})
	require.NoError(t, err)
	waiting, err := runs.Request(admin, model.NewRun{Project: "builder", Recipe: "check"})
	require.NoError(t, err)
	open, err := runs.Request(admin, model.NewRun{Project: "builder", Recipe: "check", Ref: new(commitHash)})
	require.NoError(t, err)
	_, err = runs.Queue(t.Context(), open.ID, model.Snapshot{Commit: commitHash, Tree: commitHash}, model.TreeTotals{Files: 1}, model.Stages{}) // its intake (B92)
	require.NoError(t, err)
	_, err = runs.Abort(t.Context(), waiting.ID, model.SummaryNoPush)
	require.NoError(t, err)

	events := &testapplication.Events{}
	figures, err := service.NewFiguresService(&service.FiguresServiceOptions{
		RunRepository: repositories.Runs, Emitter: events, TimeZone: time.UTC, Slots: func() (int, int) { return 0, 4 },
	})
	require.NoError(t, err)
	require.Zero(t, figures.Snapshot("").Queued, "nothing before the rebuild")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ran := make(chan error, 1)
	go func() { ran <- figures.Run(ctx) }()
	figures.Resync(t.Context())
	events.AwaitFields(t, map[string]string{"name": "figures.rebuild", "outcome": "success"})
	rebuilt := figures.Snapshot("builder")
	require.False(t, rebuilt.Rebuilding)
	require.Equal(t, 1, rebuilt.Queued, "the open run")
	require.Zero(t, rebuilt.Waiting, "the cancelled one is no longer open")
	cancel()
	require.NoError(t, testapplication.Receive(t, ran, testapplication.AwaitDeadline, "ran"))
}

func TestFiguresSayTheyRebuildUntilTheyDid(t *testing.T) {
	t.Parallel()
	figures := newFigures(t, figureClock)
	figures.Resync(t.Context())
	require.True(t, figures.Snapshot("").Rebuilding, "asked, not yet rebuilt: Run is not running")
}

func TestASlotChangeIsAnnounced(t *testing.T) {
	t.Parallel()
	figures := newFigures(t, figureClock)
	changes := make(chan livewire.Change, 4)
	inner := &blockingFeed{started: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		_ = figures.Feed(inner).Run(ctx, func(change livewire.Change) { changes <- change }, func() {})
	}()
	testapplication.Receive(t, inner.started, testapplication.AwaitDeadline, "inner.started")
	figures.SlotsChanged()
	require.Equal(t, service.FiguresTable, testapplication.Receive(t, changes, testapplication.AwaitDeadline, "changes").Table, "the slots in use are part of the figures")
}

// blockingFeed is an inner change feed that delivers nothing until its context ends.
type blockingFeed struct{ started chan struct{} }

func (f *blockingFeed) Run(ctx context.Context, _ func(livewire.Change), _ func()) error {
	close(f.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestAResyncDuringARebuildWaitsForItsEnd(t *testing.T) {
	t.Parallel()
	figures := newFiguresOn(t, movingFigureClock())
	started, release := figures.HoldRebuilds()
	arms := make(chan time.Duration, 64)
	figures.OnArm(func(wait time.Duration) {
		select {
		case arms <- wait:
		default: // a busy loop overflows it; the assertions below see that
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	ran := make(chan error, 1)
	figures.Resync(ctx)
	go func() { ran <- figures.Run(ctx) }()
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	// Run arms twice before it waits, each before or after the rebuild's read began: as it starts
	// the rebuild, and once more for the wake the Resync before Run left. Then it waits.
	testapplication.Receive(t, arms, testapplication.AwaitDeadline, "arms")
	testapplication.Receive(t, arms, testapplication.AwaitDeadline, "arms")

	figures.Resync(ctx) // while the first rebuild reads
	require.Greater(t, testapplication.Receive(t, arms, testapplication.AwaitDeadline, "arms"), time.Minute, "no rebuild deadline while a rebuild is active: Run waits for its end (B1)")
	require.Empty(t, arms, "one wait armed, no loop")
	release <- struct{}{}
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started") // the due rebuild starts once the active one returned
	testapplication.Receive(t, arms, testapplication.AwaitDeadline, "arms")       // and Run arms its wait as it starts it
	release <- struct{}{}
	testapplication.Receive(t, arms, testapplication.AwaitDeadline, "arms") // Run armed its wait after the second rebuild
	require.False(t, figures.Snapshot("").Rebuilding)
	select {
	case <-started:
		t.Fatal("a third rebuild started: one resync asks for one")
	default:
	}
	cancel()
	require.NoError(t, testapplication.Receive(t, ran, testapplication.AwaitDeadline, "ran"))
}
