package service

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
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

func TestTheWindowsBoundFollowsItsPackBytes(t *testing.T) {
	t.Parallel()
	require.Equal(t, 120*time.Second, windowBound(0))
	require.Equal(t, 376*time.Second, windowBound(1<<30), "6.3 minutes at 1 GiB")
	require.Equal(t, 2168*time.Second, windowBound(8<<30), "36 minutes at 8 GiB")
}

// collectingRemote is a housekeeping remote of repositories with fixed pack bytes, whose windows
// end as results says.
type collectingRemote struct {
	HousekeepingRemote
	mutex     sync.Mutex
	projects  []uuid.UUID
	packBytes map[uuid.UUID]int64
	results   map[uuid.UUID]model.CollectionResult
	drains    map[uuid.UUID]time.Duration
}

func (r *collectingRemote) Projects() ([]uuid.UUID, error) { return r.projects, nil }

func (r *collectingRemote) PackBytes(project uuid.UUID) (int64, error) {
	return r.packBytes[project], nil
}

func (r *collectingRemote) CollectedAt(uuid.UUID) time.Time { return time.Time{} }

func (r *collectingRemote) Collect(_ context.Context, project uuid.UUID, options model.CollectOptions) model.Collection {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.drains[project] = options.Drain
	return model.Collection{Result: r.results[project]}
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
	remote := &collectingRemote{packBytes: packBytes, results: map[uuid.UUID]model.CollectionResult{}, drains: map[uuid.UUID]time.Duration{}}
	for project := range packBytes {
		remote.projects = append(remote.projects, project)
		remote.results[project] = model.CollectionCollected
	}
	record := &requestingRecord{requested: map[uuid.UUID]bool{}}
	service := &HousekeepingService{remote: remote, record: record, now: time.Now, room: &RoomLedger{}}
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
	require.Positive(t, service.collections.oldestFailing(time.Now().Add(time.Hour)), "busy is failing")
	require.NoError(t, service.collectStep(ctx, newPassReport(), true))
	require.True(t, record.requested[busy], "an eventual window of its own")

	remote.results[busy] = model.CollectionCollected
	require.NoError(t, service.Collect(ctx, model.CollectionPayload{ProjectID: busy, Eventual: true}))
	require.Equal(t, eventualDrain, remote.drains[busy])
	require.Zero(t, service.collections.oldestFailing(time.Now()), "collected: no alert")
	require.Zero(t, service.collections.state(busy).busy)

	service.collections.record(busy, model.CollectionNotReached, time.Now())
	require.Zero(t, service.collections.oldestFailing(time.Now()), "not reached is no failure")
}
