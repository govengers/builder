package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

func TestTheRoomLedgerReservesWithinTheFreeSpace(t *testing.T) {
	t.Parallel()
	ledger := &RoomLedger{free: func() (int64, error) { return 100, nil }, memory: func() (int64, bool) { return 1 << 40, true }}
	first, err := ledger.Reserve(60)
	require.NoError(t, err)
	_, err = ledger.Reserve(40)
	require.ErrorIs(t, err, model.ErrNoRoom, "60 held and 40 asked leave nothing")
	first()
	first() // twice is harmless
	second, err := ledger.Reserve(40)
	require.NoError(t, err)
	second()

	_, err = ledger.AdmitWindow(t.Context(), 50, 1)
	require.ErrorIs(t, err, model.ErrNoRoom, "a window reserves twice its pack bytes")
	short := &RoomLedger{free: func() (int64, error) { return 1 << 40, nil }, memory: func() (int64, bool) { return windowMemoryBase, true }}
	_, err = short.AdmitWindow(t.Context(), 1, 1000)
	require.ErrorIs(t, err, model.ErrNoRoom, "too little memory for its objects")
	unknown := &RoomLedger{free: func() (int64, error) { return 1 << 40, nil }, memory: func() (int64, bool) { return 0, false }}
	release, err := unknown.AdmitWindow(t.Context(), 1, 1000)
	require.NoError(t, err, "memory that cannot be read is no refusal")
	release()
}

// A floor binds what is reserved while it is held, not only the reservation that named it.
func TestTheHighestFloorHeldBindsEveryReservation(t *testing.T) {
	t.Parallel()
	ledger := &RoomLedger{free: func() (int64, error) { return 100, nil }, memory: func() (int64, bool) { return 0, false }}
	low, err := ledger.ReserveAbove(10, 20)
	require.NoError(t, err)
	high, err := ledger.ReserveAbove(10, 60)
	require.NoError(t, err)

	_, err = ledger.Reserve(20)
	require.ErrorIs(t, err, model.ErrNoRoom, "20 held and 20 asked would leave less than 60")
	high()
	after, err := ledger.Reserve(20)
	require.NoError(t, err, "the floor went with its reservation")
	_, err = ledger.Reserve(50)
	require.ErrorIs(t, err, model.ErrNoRoom, "the lower floor still holds")
	low()
	after()
	last, err := ledger.Reserve(99)
	require.NoError(t, err)
	last()
}

func TestTheWindowsBoundFollowsItsPackBytes(t *testing.T) {
	t.Parallel()
	require.Equal(t, 120*time.Second, windowBound(0))
	require.Equal(t, 376*time.Second, windowBound(1<<30), "6.3 minutes at 1 GiB")
	require.Equal(t, 2168*time.Second, windowBound(8<<30), "36 minutes at 8 GiB")
}

// collectingRemote is a housekeeping remote of repositories with fixed pack bytes, whose windows
// end as results says once their admission, given grown's pack bytes where set, let them run; a
// window takes took of the pass's time.
type collectingRemote struct {
	HousekeepingRemote
	mutex       sync.Mutex
	projects    []uuid.UUID
	packBytes   map[uuid.UUID]int64
	grown       map[uuid.UUID]int64
	results     map[uuid.UUID]model.CollectionResult
	drains      map[uuid.UUID]time.Duration
	uncollected map[uuid.UUID]time.Time
	collectedAt map[uuid.UUID]time.Time
	afterError  error
	took        time.Duration
}

func (r *collectingRemote) Projects() ([]uuid.UUID, error) { return r.projects, nil }

func (r *collectingRemote) PackBytes(project uuid.UUID) (int64, error) {
	return r.packBytes[project], nil
}

func (r *collectingRemote) CollectedAt(project uuid.UUID) time.Time { return r.collectedAt[project] }

func (r *collectingRemote) UncollectedSince(project uuid.UUID) time.Time {
	return r.uncollected[project]
}

func (r *collectingRemote) Collect(ctx context.Context, project uuid.UUID, options model.CollectOptions) model.Collection {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.drains[project] = options.Drain
	if ctx.Err() != nil {
		return model.Collection{Result: model.CollectionFailed, Reason: ctx.Err()}
	}
	packBytes, grew := r.grown[project]
	if !grew {
		packBytes = r.packBytes[project]
	}
	release, err := options.Admit(ctx, packBytes, 1)
	switch {
	case errors.Is(err, model.ErrNoTime):
		return model.Collection{Result: model.CollectionNotReached, Reason: err}
	case err != nil:
		return model.Collection{Result: model.CollectionNoRoom, Reason: err}
	}
	defer release()
	time.Sleep(r.took) //nolint:forbidigo // the time the fake takes
	if r.results[project] == model.CollectionCollected {
		r.collectedAt[project] = time.Now()
	}
	return model.Collection{
		Result: r.results[project], Before: model.ObjectCounts{PackBytes: r.packBytes[project]}, AfterError: r.afterError,
	}
}

// requestingRecord records the collections a pass requests.
type requestingRecord struct {
	HousekeepingRecord
	requested map[uuid.UUID]bool // project, eventual
}

func (r *requestingRecord) RequestCollection(_ context.Context, project uuid.UUID, eventual bool) error {
	r.requested[project] = eventual
	return nil
}

func newCollecting(t *testing.T, packBytes map[uuid.UUID]int64) (*HousekeepingService, *collectingRemote, *requestingRecord) {
	t.Helper()
	remote := &collectingRemote{
		packBytes: packBytes, grown: map[uuid.UUID]int64{}, results: map[uuid.UUID]model.CollectionResult{}, drains: map[uuid.UUID]time.Duration{},
		uncollected: map[uuid.UUID]time.Time{}, collectedAt: map[uuid.UUID]time.Time{},
	}
	for project := range packBytes {
		remote.projects = append(remote.projects, project)
		remote.results[project] = model.CollectionCollected
	}
	record := &requestingRecord{requested: map[uuid.UUID]bool{}}
	room := &RoomLedger{free: func() (int64, error) { return 1 << 50, nil }, memory: func() (int64, bool) { return 0, false }}
	service := &HousekeepingService{remote: remote, record: record, now: time.Now, room: room}
	var err error
	service.collectionMetrics, err = newCollectionMetrics(prometheus.NewRegistry(), "test", func() float64 { return 0 })
	require.NoError(t, err)
	return service, remote, record
}

func resultsOf(report *passReport) map[uuid.UUID]model.CollectionResult {
	results := map[uuid.UUID]model.CollectionResult{}
	for _, collection := range report.collections {
		results[collection.project] = collection.collection.Result
	}
	return results
}

// A pass collects what fits its time; a window over 10 minutes waits for the daily pass, one that
// never fits a pass and an eventual one go to a job of their own (B117).
func TestAPassStartsOnlyTheWindowsItHasTimeFor(t *testing.T) {
	t.Parallel()
	small, oneGiB, twoGiB, huge := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	packBytes := map[uuid.UUID]int64{small: 1 << 20, oneGiB: 1 << 30, twoGiB: 2 << 30, huge: 8 << 30}

	service, _, record := newCollecting(t, packBytes)
	report := newPassReport()
	ctx, cancel := context.WithTimeout(t.Context(), passLimit-measureReserve)
	defer cancel()
	require.NoError(t, service.collectStep(ctx, report, false))
	results := resultsOf(report)
	require.Equal(t, model.CollectionCollected, results[small])
	require.Equal(t, model.CollectionCollected, results[oneGiB], "6.8 minutes: no long window")
	require.Equal(t, model.CollectionNotReached, results[twoGiB], "over 10 minutes: only after the daily pass")
	require.Equal(t, model.CollectionNotReached, results[huge])
	require.Empty(t, record.requested, "no job after a pass that is not the daily one")

	service, _, record = newCollecting(t, packBytes)
	report = newPassReport()
	require.NoError(t, service.collectStep(ctx, report, true))
	results = resultsOf(report)
	require.Equal(t, model.CollectionCollected, results[twoGiB], "the daily pass starts it")
	require.Contains(t, record.requested, huge, "it never fits a pass: a job of its own")
	require.False(t, record.requested[huge])

	service, _, _ = newCollecting(t, packBytes)
	report = newPassReport()
	short, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	require.NoError(t, service.collectStep(short, report, true))
	results = resultsOf(report)
	require.Equal(t, model.CollectionNotReached, results[oneGiB], "the pass's time left does not cover it")
	require.Equal(t, model.CollectionNotReached, results[small], "not even 150 s left")
}

// After 3 passes in a row in which a repository was busy, the daily pass gives it an eventual
// window of its own, whose drain waits up to the longest hold budget (B117); a repository the
// pass merely did not reach is no failure.
func TestARepositoryBusyThreePassesInARowGetsAnEventualWindow(t *testing.T) {
	t.Parallel()
	busy := uuid.New()
	service, remote, record := newCollecting(t, map[uuid.UUID]int64{busy: 1 << 20})
	remote.results[busy] = model.CollectionBusy
	ctx, cancel := context.WithTimeout(t.Context(), passLimit-measureReserve)
	defer cancel()
	for range eventualAfter {
		require.NoError(t, service.collectStep(ctx, newPassReport(), true))
	}
	require.Empty(t, record.requested)
	remote.uncollected[busy] = time.Now().Add(-time.Hour)
	require.Positive(t, service.oldestFailing(), "busy is failing")
	require.NoError(t, service.collectStep(ctx, newPassReport(), true))
	require.True(t, record.requested[busy], "an eventual window of its own")

	remote.results[busy] = model.CollectionCollected
	require.NoError(t, service.Collect(ctx, model.CollectionPayload{ProjectID: busy, Eventual: true}))
	require.Equal(t, eventualDrain, remote.drains[busy])
	require.Zero(t, service.oldestFailing(), "collected: no alert")
	require.Zero(t, service.collections.state(busy).busy)

	service.collections.record(busy, model.CollectionNotReached, time.Now())
	require.Zero(t, service.oldestFailing(), "not reached is no failure")
}

// Repositories a pass did not reach keep their turn ahead of one whose last attempt failed, so a
// failing repository never starves the others; one whose window ran into its bound twice in a row
// gets a job of its own after the daily pass (B117).
func TestAFailingRepositoryDoesNotStarveTheOthers(t *testing.T) {
	t.Parallel()
	failing, first, second := uuid.New(), uuid.New(), uuid.New()
	service, remote, record := newCollecting(t, map[uuid.UUID]int64{failing: 1 << 20, first: 1 << 20, second: 1 << 20})
	remote.projects = []uuid.UUID{failing, first, second} // never collected: this order within a rank
	remote.results[failing] = model.CollectionTimedOut
	remote.took = 1500 * time.Millisecond
	onlyOne := func(daily bool) map[uuid.UUID]model.CollectionResult {
		ctx, cancel := context.WithTimeout(t.Context(), collectionDrain+windowBound(1<<20)+time.Second) // room for one window
		defer cancel()
		report := newPassReport()
		require.NoError(t, service.collectStep(ctx, report, daily))
		return resultsOf(report)
	}

	results := onlyOne(false)
	require.Equal(t, model.CollectionTimedOut, results[failing])
	require.Equal(t, model.CollectionNotReached, results[first])
	require.Equal(t, model.CollectionNotReached, results[second])

	results = onlyOne(false)
	require.Equal(t, model.CollectionCollected, results[first], "not reached: ahead of the failing one")
	require.Equal(t, model.CollectionNotReached, results[second])
	require.Equal(t, model.CollectionNotReached, results[failing])
	require.Equal(t, model.CollectionTimedOut, service.collections.state(failing).last, "not reached keeps its last attempt")

	results = onlyOne(false)
	require.Equal(t, model.CollectionCollected, results[second])
	require.Equal(t, model.CollectionNotReached, results[failing])

	remote.took = 0
	results = onlyOne(false)
	require.Equal(t, model.CollectionTimedOut, results[failing], "its turn once the others had theirs")
	require.Empty(t, record.requested)
	require.Equal(t, model.CollectionNotReached, onlyOne(false)[failing], "twice in a row: not in a pass that is not the daily one")
	onlyOne(true)
	require.Contains(t, record.requested, failing, "a job of its own after the daily pass")
	require.False(t, record.requested[failing], "not an eventual one")
}

// A window whose repository grew between the pass's plan and its exclusive lock is admitted with
// the measure taken there: past 10 minutes outside the daily pass, or past the pass's time left,
// it gives the repository back as not reached (B117).
func TestAWindowIsAdmittedWithItsMeasureUnderTheLock(t *testing.T) {
	t.Parallel()
	growing := uuid.New()
	service, remote, _ := newCollecting(t, map[uuid.UUID]int64{growing: 1 << 30})
	remote.grown[growing] = 2 << 30 // 30 s + 632 s: a long window now
	ctx, cancel := context.WithTimeout(t.Context(), passLimit-measureReserve)
	defer cancel()
	report := newPassReport()
	require.NoError(t, service.collectStep(ctx, report, false))
	require.Equal(t, model.CollectionNotReached, resultsOf(report)[growing], "past 10 minutes outside the daily pass")
	report = newPassReport()
	require.NoError(t, service.collectStep(ctx, report, true))
	require.Equal(t, model.CollectionCollected, resultsOf(report)[growing], "the daily pass runs it")

	remote.grown[growing] = 1200 << 20 // a bound of 420 s
	short, stop := context.WithTimeout(t.Context(), collectionDrain+windowBound(1<<30)+5*time.Second)
	defer stop()
	report = newPassReport()
	require.NoError(t, service.collectStep(short, report, false))
	require.Equal(t, model.CollectionNotReached, resultsOf(report)[growing], "past the pass's time left")
}

// A window its own context ended (a pause or a stop of the server) is no attempt: the repository
// is not reached and its last attempt stays (B117).
func TestAWindowThePauseEndedIsNoAttempt(t *testing.T) {
	t.Parallel()
	project := uuid.New()
	service, _, _ := newCollecting(t, map[uuid.UUID]int64{project: 1 << 20})
	service.collections.record(project, model.CollectionBusy, time.Now())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	collected := service.collectOne(ctx, project, collectionDrain, inPass)
	require.Equal(t, model.CollectionNotReached, collected.collection.Result)
	state := service.collections.state(project)
	require.Equal(t, model.CollectionBusy, state.last)
	require.Equal(t, 1, state.busy, "the busy passes in a row go on")
}

// The alert's age comes from the repository's files, so a restart keeps it once a pass found the
// repository failing again; a pass that does not reach it keeps the failure (B117).
func TestTheOldestFailingAgeOutlastsARestart(t *testing.T) {
	t.Parallel()
	project := uuid.New()
	service, remote, _ := newCollecting(t, map[uuid.UUID]int64{project: 1 << 20})
	remote.uncollected[project] = time.Now().Add(-4 * 24 * time.Hour)
	service.collections.record(project, model.CollectionFailed, time.Now())
	require.InDelta(t, (4 * 24 * time.Hour).Seconds(), service.oldestFailing().Seconds(), 60)
	service.collections.record(project, model.CollectionNotReached, time.Now())
	require.InDelta(t, (4 * 24 * time.Hour).Seconds(), service.oldestFailing().Seconds(), 60, "not reached keeps the failure")

	restarted, restartedRemote, _ := newCollecting(t, map[uuid.UUID]int64{project: 1 << 20})
	restartedRemote.uncollected[project] = remote.uncollected[project]
	require.Zero(t, restarted.oldestFailing(), "nothing known before the next pass")
	restarted.collections.record(project, model.CollectionTimedOut, time.Now())
	require.InDelta(t, (4 * 24 * time.Hour).Seconds(), restarted.oldestFailing().Seconds(), 60, "the age from the files, not from the restart")
}

// A repository whose attempt failed for a passing reason and that a full pass then did not reach
// rises to the front with the others not reached, and takes its turn among them by its last
// attempt: it is attempted again however full the passes stay (B117).
func TestAFailedRepositoryIsTriedAgainAmongTheNotReached(t *testing.T) {
	t.Parallel()
	failed, first, second := uuid.New(), uuid.New(), uuid.New()
	service, remote, _ := newCollecting(t, map[uuid.UUID]int64{failed: 1 << 20, first: 1 << 20, second: 1 << 20})
	remote.projects = []uuid.UUID{failed, first, second}
	remote.collectedAt[failed] = time.Now().Add(-3 * time.Hour) // the oldest collection
	remote.collectedAt[first] = time.Now().Add(-2 * time.Hour)
	remote.collectedAt[second] = time.Now().Add(-time.Hour)
	remote.results[failed] = model.CollectionNoRoom // the disk briefly full
	remote.took = 1500 * time.Millisecond
	onlyOne := func() map[uuid.UUID]model.CollectionResult {
		ctx, cancel := context.WithTimeout(t.Context(), collectionDrain+windowBound(1<<20)+time.Second) // room for one window
		defer cancel()
		report := newPassReport()
		require.NoError(t, service.collectStep(ctx, report, false))
		return resultsOf(report)
	}

	require.Equal(t, model.CollectionNoRoom, onlyOne()[failed])
	remote.results[failed] = model.CollectionCollected // the room is back
	results := onlyOne()
	require.Equal(t, model.CollectionCollected, results[first], "not reached: ahead of the failed one")
	require.Equal(t, model.CollectionNotReached, results[failed])
	results = onlyOne()
	require.Equal(t, model.CollectionCollected, results[second], "the other one not reached, its turn older")
	require.Equal(t, model.CollectionNotReached, results[failed])
	require.Equal(t, model.CollectionCollected, onlyOne()[failed], "not reached again: its turn now")
}

// A measure after the window that failed leaves the freed bytes alone and names its error on the
// wide event, never all the bytes before as freed (B117).
func TestAnUnmeasuredWindowFreesNothing(t *testing.T) {
	t.Parallel()
	project := uuid.New()
	service, remote, _ := newCollecting(t, map[uuid.UUID]int64{project: 1 << 20})
	remote.afterError = errors.New("the measure after the window: context deadline exceeded")
	collected := service.collectOne(t.Context(), project, collectionDrain, inPass)
	require.Equal(t, model.CollectionCollected, collected.collection.Result)
	require.Zero(t, testutil.ToFloat64(service.collectionMetrics.freed), "no measure, nothing freed")
	require.Equal(t, remote.afterError.Error(), collected.fields()["measure_error"])

	remote.afterError = nil
	collected = service.collectOne(t.Context(), project, collectionDrain, inPass)
	require.InDelta(t, float64(1<<20), testutil.ToFloat64(service.collectionMetrics.freed), 0, "measured: all of it went")
	require.NotContains(t, collected.fields(), "measure_error")
}

// growingRepositories are the real repositories, whose windows see their repository grow during
// the drain: the bound from the measure under the exclusive lock is far longer than the one from
// the files before the drain.
type growingRepositories struct {
	*git.Repositories
}

func (g growingRepositories) Collect(ctx context.Context, project uuid.UUID, options model.CollectOptions) model.Collection {
	calls := 0
	bound := options.Bound
	options.Bound = func(packBytes int64) time.Duration {
		calls++
		if calls == 1 {
			return bound(packBytes)
		}
		return bound(packBytes) + 20*time.Minute // what landed while the drain waited
	}
	return g.Repositories.Collect(ctx, project, options)
}

// A job of its own moves the end it promised later once, from the measure under the exclusive
// lock, and collects a repository that grew during its drain; a window in a pass keeps its promise
// and gives the repository back (B117).
func TestAJobCollectsARepositoryThatGrewDuringItsDrain(t *testing.T) {
	t.Parallel()
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: "git", DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	growing := uuid.New()
	require.NoError(t, repositories.Ensure(t.Context(), growing))
	service, _, _ := newCollecting(t, map[uuid.UUID]int64{growing: 0})
	service.remote = growingRepositories{repositories}

	require.Equal(t, model.CollectionNotReached, service.collectOne(t.Context(), growing, collectionDrain, inDailyPass).collection.Result,
		"a pass keeps the end it promised")
	require.NoError(t, service.Collect(t.Context(), model.CollectionPayload{ProjectID: growing}))
	require.Equal(t, model.CollectionCollected, service.collections.state(growing).last, "the job moved its end and ran")
	require.False(t, repositories.CollectedAt(growing).IsZero())
}

// Repositories take their turns within a rank by their last attempt, oldest first: two that keep
// failing do not hold the front between them, and a healthy and a busy repository progress too,
// however full the passes stay (B117).
func TestEveryRepositoryProgressesWhileOthersKeepFailing(t *testing.T) {
	t.Parallel()
	failingOne, failingTwo, healthy, busy := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	service, remote, _ := newCollecting(t, map[uuid.UUID]int64{failingOne: 1 << 20, failingTwo: 1 << 20, healthy: 1 << 20, busy: 1 << 20})
	remote.projects = []uuid.UUID{failingOne, failingTwo, healthy, busy}
	remote.collectedAt[failingOne] = time.Now().Add(-4 * time.Hour) // the oldest collections
	remote.collectedAt[failingTwo] = time.Now().Add(-3 * time.Hour)
	remote.collectedAt[healthy] = time.Now().Add(-2 * time.Hour)
	remote.collectedAt[busy] = time.Now().Add(-time.Hour)
	remote.results[failingOne] = model.CollectionFailed
	remote.results[failingTwo] = model.CollectionNoRoom
	remote.results[busy] = model.CollectionBusy
	remote.took = 1100 * time.Millisecond
	attempts := map[uuid.UUID]int{}
	for range 8 {
		ctx, cancel := context.WithTimeout(t.Context(), collectionDrain+windowBound(1<<20)+time.Second) // room for one window
		report := newPassReport()
		require.NoError(t, service.collectStep(ctx, report, false))
		cancel()
		for project, result := range resultsOf(report) {
			if result != model.CollectionNotReached {
				attempts[project]++
			}
		}
	}
	for name, project := range map[string]uuid.UUID{"failing one": failingOne, "failing two": failingTwo, "healthy": healthy, "busy": busy} {
		require.GreaterOrEqual(t, attempts[project], 2, "%s had its turns: %v", name, attempts)
	}
}

// The free space is read while no reservation can come or go: one read before could miss the bytes
// of an upload that has let its reservation go since.
func TestTheRoomLedgerReadsTheFreeSpaceUnderItsMutex(t *testing.T) {
	t.Parallel()
	ledger := &RoomLedger{memory: func() (int64, bool) { return 0, false }}
	ledger.free = func() (int64, error) {
		require.False(t, ledger.mutex.TryLock())
		return 100, nil
	}

	release, err := ledger.Reserve(1)

	require.NoError(t, err)
	release()
}

// A collection that the server's pause or stop ends is not done: its job hears so, to run again.
func TestAnInterruptedCollectionIsNotDone(t *testing.T) {
	t.Parallel()
	project := uuid.New()
	service, _, _ := newCollecting(t, map[uuid.UUID]int64{project: 1 << 20})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, service.Collect(ctx, model.CollectionPayload{ProjectID: project}), context.Canceled)
}
