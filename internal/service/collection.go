package service

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
)

// The bounds of the object collection's windows (B117).
const (
	// collectionDrain bounds a window's wait for the holds in flight.
	collectionDrain = 30 * time.Second
	// eventualDrain bounds an eventual window's wait: the longest budget of a hold as configured.
	// Until W5b that is a push's duration; the origin's fetch steps (W5b) raise it to the largest
	// hold budget, a fetch step's (2288 s with the default origin limits, B112, B117).
	eventualDrain = PushDuration
	// ownJobAfter is how many windows in a row of a repository ran into their bound before its
	// window runs in a job of its own, after the daily pass, so it no longer spends every pass.
	ownJobAfter = 2
	// eventualAfter is how many passes in a row a repository was busy before its window waits for
	// the holds in flight longer.
	eventualAfter = 3
	// windowBase and windowPerMebibyte make a window's bound from its repository's pack bytes:
	// measured 70 s for 600 MB on one thread, doubled for a slower host.
	windowBase        = 120 * time.Second
	windowPerMebibyte = 250 * time.Millisecond
	// longWindow is the drain and bound above which a window runs only after the daily pass.
	longWindow = 10 * time.Minute
	// windowMemoryPerObject and windowMemoryBase are a window's memory: measured 1.29 GB for 1.45
	// million objects, with pack.windowMemory's 256 MiB besides.
	windowMemoryPerObject = 1 << 10
	windowMemoryBase      = 256 << 20
)

// windowBound is the bound of a window of a repository of packBytes.
func windowBound(packBytes int64) time.Duration {
	return windowBase + time.Duration(packBytes>>20)*windowPerMebibyte
}

// RoomLedger reserves room on the data volume (B112, B117): a reservation is taken only while the
// volume's free space exceeds every reservation held plus it, and is released by its holder. The
// origin's fetches (W5b) reserve in the same ledger.
type RoomLedger struct {
	free     func() (int64, error)
	memory   func() (int64, bool)
	mutex    sync.Mutex
	reserved int64
	// floors are the free bytes each reservation held asked to leave, counted by value.
	floors map[int64]int
}

// NewRoomLedger is the ledger of the volume that holds directory, and of the memory the server may
// use: its cgroup's limit when it has one, else the host's available memory.
func NewRoomLedger(directory string) *RoomLedger {
	return &RoomLedger{
		free: func() (int64, error) {
			var stat syscall.Statfs_t
			if err := syscall.Statfs(directory, &stat); err != nil {
				return 0, fmt.Errorf("the data volume's free space: %w", err)
			}
			return int64(stat.Bavail * uint64(stat.Bsize)), nil //nolint:gosec // G115: a volume's bytes fit int64
		},
		memory: availableMemory,
	}
}

// AdmitWindow reserves twice the pack bytes on the volume and checks the memory a window of
// objects needs (B117): model.ErrNoRoom when either is short.
func (l *RoomLedger) AdmitWindow(_ context.Context, packBytes, objects int64) (func(), error) {
	if available, known := l.memory(); known {
		if needed := objects*windowMemoryPerObject + windowMemoryBase; available < needed {
			return nil, fmt.Errorf("%w: %d bytes of memory available, %d needed", model.ErrNoRoom, available, needed)
		}
	}
	return l.Reserve(2 * packBytes)
}

// Reserve takes size bytes of the volume: model.ErrNoRoom when the free space does not exceed
// every reservation held plus size. The answer releases it.
func (l *RoomLedger) Reserve(size int64) (func(), error) {
	return l.ReserveAbove(size, 0)
}

// ReserveAbove reserves as Reserve does, and leaves floor bytes of the volume free besides. The
// highest floor of the reservations held binds every one taken meanwhile: a later, lower one would
// take the bytes an earlier one was to leave free.
func (l *RoomLedger) ReserveAbove(size, floor int64) (func(), error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	// Read under the mutex: a reservation let go since an earlier reading has its bytes on the
	// volume by now.
	free, err := l.free()
	if err != nil {
		return nil, err
	}
	kept := floor
	for held := range l.floors {
		kept = max(kept, held)
	}
	if free-kept <= l.reserved+size {
		return nil, fmt.Errorf("%w: %d bytes free, %d reserved, %d asked, %d kept free", model.ErrNoRoom, free, l.reserved, size, kept)
	}
	l.reserved += size
	if l.floors == nil {
		l.floors = map[int64]int{}
	}
	l.floors[floor]++
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mutex.Lock()
			defer l.mutex.Unlock()
			l.reserved -= size
			if l.floors[floor]--; l.floors[floor] == 0 {
				delete(l.floors, floor)
			}
		})
	}, nil
}

// availableMemory is the memory the server may still use: the smaller of its cgroup v2's limit
// less its use, when the cgroup has a limit, and the host's MemAvailable; unknown where neither
// can be read.
func availableMemory() (int64, bool) {
	available, known := hostAvailableMemory()
	if limit, used, limited := cgroupMemory(); limited {
		left := max(0, limit-used)
		if !known || left < available {
			available, known = left, true
		}
	}
	return available, known
}

// cgroupMemory reads cgroup v2's memory.max and memory.current of the server's own cgroup.
func cgroupMemory() (int64, int64, bool) {
	limit, err := os.ReadFile("/sys/fs/cgroup/memory.max")
	if err != nil || strings.TrimSpace(string(limit)) == "max" {
		return 0, 0, false
	}
	used, err := os.ReadFile("/sys/fs/cgroup/memory.current")
	if err != nil {
		return 0, 0, false
	}
	limitBytes, limitError := strconv.ParseInt(strings.TrimSpace(string(limit)), 10, 64)
	usedBytes, usedError := strconv.ParseInt(strings.TrimSpace(string(used)), 10, 64)
	return limitBytes, usedBytes, limitError == nil && usedError == nil
}

// hostAvailableMemory reads MemAvailable of /proc/meminfo.
func hostAvailableMemory() (int64, bool) {
	content, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0, false
	}
	scanner := bufio.NewScanner(bytes.NewReader(content))
	for scanner.Scan() {
		if value, found := strings.CutPrefix(scanner.Text(), "MemAvailable:"); found {
			kibibytes, err := strconv.ParseInt(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(value), "kB")), 10, 64)
			return kibibytes << 10, err == nil
		}
	}
	return 0, false
}

// collectionState is what the passes know of one repository: how many attempts in a row found it
// busy and ran into their bound, how and when its last attempt ended, and whether the last pass
// did not reach it. A pass that does not reach a repository changes nothing of its last attempt.
type collectionState struct {
	busy      int
	timedOut  int
	last      model.CollectionResult
	attempted time.Time
	skipped   bool
}

// failed says whether the repository's last attempt failed for a reason of its own: not busy,
// which the next pass tries first, and not merely not reached; a repository without an attempt
// has not failed.
func (c collectionState) failed() bool {
	return c.last.Failing() && c.last != model.CollectionBusy
}

// rank orders a pass's repositories (B117): the ones a pass did not reach or found busy first,
// whatever their last attempt, so they keep their turn across passes, then those whose last
// attempt went well or that had none, then those whose last attempt failed. A failed repository
// a full pass did not reach rises to the front for the next pass: the alternation bounds the wait
// both of the failing repository and of the others.
func (c collectionState) rank() int {
	switch {
	case c.skipped || c.last == model.CollectionBusy:
		return 0
	case c.failed():
		return 2
	default:
		return 1
	}
}

// collections is the state of every repository's collection, kept in memory: a restart begins
// counting anew, which only delays an eventual window or a job of its own; the alert's age comes
// from the repository's files (UncollectedSince).
type collections struct {
	mutex  sync.Mutex
	states map[uuid.UUID]*collectionState
}

func (c *collections) state(project uuid.UUID) collectionState {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if state, found := c.states[project]; found {
		return *state
	}
	return collectionState{}
}

// record notes how a repository's window went at now, or that the pass did not reach it.
func (c *collections) record(project uuid.UUID, result model.CollectionResult, now time.Time) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.states == nil {
		c.states = map[uuid.UUID]*collectionState{}
	}
	state, found := c.states[project]
	if !found {
		state = &collectionState{}
		c.states[project] = state
	}
	if result == model.CollectionNotReached {
		state.skipped = true
		return
	}
	state.skipped, state.last, state.attempted = false, result, now
	state.busy = countInARow(state.busy, result == model.CollectionBusy)
	state.timedOut = countInARow(state.timedOut, result == model.CollectionTimedOut)
}

// countInARow is count one more when again, else 0.
func countInARow(count int, again bool) int {
	if again {
		return count + 1
	}
	return 0
}

// failing answers the repositories whose last attempt failed.
func (c *collections) failing() []uuid.UUID {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	var failing []uuid.UUID
	for project, state := range c.states {
		if state.last.Failing() {
			failing = append(failing, project)
		}
	}
	return failing
}

// oldestFailing is how long the repository failing longest has waited for a window that ran to its
// end, from its files, so a restart keeps it once the next pass found it failing again.
func (s *HousekeepingService) oldestFailing() time.Duration {
	var oldest time.Duration
	for _, project := range s.collections.failing() {
		if since := s.remote.UncollectedSince(project); !since.IsZero() {
			oldest = max(oldest, s.now().Sub(since))
		}
	}
	return oldest
}

// collectionMetrics are the metrics of the windows (B117).
type collectionMetrics struct {
	collections *prometheus.CounterVec
	window      *prometheus.HistogramVec
	freed       prometheus.Counter
	notReached  prometheus.Gauge
}

func newCollectionMetrics(registerer prometheus.Registerer, namespace string, failing func() float64) (*collectionMetrics, error) {
	metrics := &collectionMetrics{
		collections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "git", Name: "collections_total",
			Help: "Object collections of a repository, by result: collected, busy, no_room, dangling, timed_out, failed, not_reached (B117).",
		}, []string{"result"}),
		window: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "git", Name: "collection_window_seconds",
			Help:    "Duration of a collection's window, from its drain to its end, by result.",
			Buckets: []float64{1, 5, 15, 60, 120, 300, 600, 1800, 3600},
		}, []string{"result"}),
		freed: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "git", Name: "collection_freed_bytes_total",
			Help: "Pack bytes the collections removed.",
		}),
		notReached: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "git", Name: "collection_not_reached",
			Help: "Repositories the last pass had no time for; they are first in the next pass.",
		}),
	}
	for _, result := range model.CollectionResults() {
		metrics.collections.WithLabelValues(string(result))
		metrics.window.WithLabelValues(string(result))
	}
	oldest := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "git", Name: "collection_oldest_failing_seconds",
		Help: "Since when the collection of the repository failing longest fails (busy, no_room, dangling, timed_out, failed); 0 without one.",
	}, failing)
	for _, collector := range []prometheus.Collector{metrics.collections, metrics.window, metrics.freed, metrics.notReached, oldest} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("housekeeping service: register the collection's metrics: %w", err)
		}
	}
	return metrics, nil
}

// collectionReport is one repository's collection on a wide event.
type collectionReport struct {
	project    uuid.UUID
	collection model.Collection
}

func (r collectionReport) fields() map[string]any {
	fields := map[string]any{
		"project": r.project.String(), "result": string(r.collection.Result),
		"drain_ms": r.collection.Drain.Milliseconds(), "window_ms": r.collection.Window.Milliseconds(),
		"pack_bytes_before": r.collection.Before.PackBytes, "pack_bytes_after": r.collection.After.PackBytes,
		"packs_before": r.collection.Before.Packs, "packs_after": r.collection.After.Packs,
		"objects_before": r.collection.Before.Objects, "objects_after": r.collection.After.Objects,
	}
	if r.collection.Reason != nil {
		fields["reason"] = r.collection.Reason.Error()
	}
	if r.collection.AfterError != nil {
		fields["measure_error"] = r.collection.AfterError.Error()
	}
	return fields
}

// collectStep collects the repositories a pass has time for (B117), in the order rank gives, the
// oldest turn first within a rank (turn): a window starts only when the pass's time left covers
// its drain and its bound; one that never fits a pass, an eventual one and one that ran into its
// bound twice in a row are requested as a job of their own, and one longer than 10 minutes only
// after the daily pass.
func (s *HousekeepingService) collectStep(ctx context.Context, report *passReport, daily bool) error {
	projects, err := s.remote.Projects()
	if err != nil {
		return err
	}
	slices.SortStableFunc(projects, func(left, right uuid.UUID) int {
		if order := cmp.Compare(s.collections.state(left).rank(), s.collections.state(right).rank()); order != 0 {
			return order
		}
		return s.turn(left).Compare(s.turn(right))
	})
	deadline, bounded := ctx.Deadline()
	notReached := 0
	for _, project := range projects {
		packBytes, err := s.remote.PackBytes(project)
		if err != nil {
			report.failures = append(report.failures, err)
			continue
		}
		need := collectionDrain + windowBound(packBytes)
		state := s.collections.state(project)
		eventual := state.busy >= eventualAfter
		ownJob := eventual || state.timedOut >= ownJobAfter
		switch {
		case (ownJob || need > longWindow) && !daily:
			s.notReached(project, report)
			notReached++
		case ownJob || need > passLimit-measureReserve:
			if err := s.record.RequestCollection(ctx, project, eventual); err != nil {
				report.failures = append(report.failures, err)
			}
			report.collectionJobs++
		case ctx.Err() != nil || (bounded && time.Until(deadline) < need):
			s.notReached(project, report)
			notReached++
		default:
			collected := s.collectOne(ctx, project, collectionDrain, scopeOf(daily))
			if collected.collection.Result == model.CollectionNotReached {
				notReached++
			}
			report.collections = append(report.collections, collected)
		}
	}
	s.collectionMetrics.notReached.Set(float64(notReached))
	return nil
}

// turn is when the repository last had its turn: its last attempt since the start, else, from its
// files, its last collection or, never collected, its gate file (UncollectedSince). Repositories
// whose attempts keep failing so take turns with the others instead of keeping their old
// collection's place (B117).
func (s *HousekeepingService) turn(project uuid.UUID) time.Time {
	if attempted := s.collections.state(project).attempted; !attempted.IsZero() {
		return attempted
	}
	return s.remote.UncollectedSince(project)
}

// notReached records a repository the pass had no time for.
func (s *HousekeepingService) notReached(project uuid.UUID, report *passReport) {
	collection := model.Collection{Result: model.CollectionNotReached}
	s.collections.record(project, collection.Result, s.now())
	s.collectionMetrics.collections.WithLabelValues(string(collection.Result)).Inc()
	report.collections = append(report.collections, collectionReport{project: project, collection: collection})
}

// windowScope is where a window runs: in a pass, in the daily pass or in a job of its own (B117).
type windowScope int

const (
	inPass windowScope = iota
	inDailyPass
	inJob
)

// scopeOf is the scope of a window in a pass, daily or not.
func scopeOf(daily bool) windowScope {
	if daily {
		return inDailyPass
	}
	return inPass
}

// collectOne runs one repository's window with drain and records it. Outside a pass that is not
// the daily one it may run longer than 10 minutes; in a job of its own it may move the end it
// promised later once, after its drain (B117). A window that its own context ended (a pause or a
// stop of the server) is no attempt: the repository is not reached.
func (s *HousekeepingService) collectOne(ctx context.Context, project uuid.UUID, drain time.Duration, scope windowScope) collectionReport {
	collection := s.remote.Collect(ctx, project, model.CollectOptions{
		Drain: drain, Bound: windowBound, Admit: s.admitWindow(drain, scope != inPass), MayMoveEnd: scope == inJob,
	})
	if collection.Result != model.CollectionCollected && errors.Is(ctx.Err(), context.Canceled) {
		collection.Result, collection.Reason = model.CollectionNotReached, errors.Join(errors.New("the server paused or stopped"), collection.Reason)
	}
	s.collections.record(project, collection.Result, s.now())
	s.collectionMetrics.collections.WithLabelValues(string(collection.Result)).Inc()
	s.collectionMetrics.window.WithLabelValues(string(collection.Result)).Observe((collection.Drain + collection.Window).Seconds())
	measured := collection.AfterError == nil
	if collection.Result == model.CollectionCollected && measured && collection.Before.PackBytes > collection.After.PackBytes {
		s.collectionMetrics.freed.Add(float64(collection.Before.PackBytes - collection.After.PackBytes))
	}
	return collectionReport{project: project, collection: collection}
}

// admitWindow is a window's admission under its exclusive lock, with the pack bytes measured
// there (B117): the window must still fit the time its context leaves and, unless long, the 10
// minutes a pass that is not the daily one may start, else it gives the repository back
// (model.ErrNoTime); then the room is reserved.
func (s *HousekeepingService) admitWindow(drain time.Duration, long bool) func(ctx context.Context, packBytes, objects int64) (func(), error) {
	return func(ctx context.Context, packBytes, objects int64) (func(), error) {
		bound := windowBound(packBytes)
		if !long && drain+bound > longWindow {
			return nil, fmt.Errorf("%w: a window of %s grew past %s outside the daily pass", model.ErrNoTime, drain+bound, longWindow)
		}
		if deadline, bounded := ctx.Deadline(); bounded && time.Until(deadline) < bound {
			return nil, fmt.Errorf("%w: a window of %s, %s left", model.ErrNoTime, bound, time.Until(deadline).Round(time.Second))
		}
		return s.room.AdmitWindow(ctx, packBytes, objects)
	}
}

// Collect runs a window of its own for one repository (B117): one that never fits a pass, or an
// eventual one after 3 busy passes, which waits for the holds in flight up to eventualDrain. Its
// budget is its drain and then its bound, whose clock starts at admission from the measure under
// the exclusive lock, so a repository that grew during a long drain is still collected; a window
// that still finds the repository busy records it, and the alert on the oldest failing repository
// names it.
func (s *HousekeepingService) Collect(ctx context.Context, payload model.CollectionPayload) error {
	we := wideevent.FromContext(ctx)
	drain := collectionDrain
	if payload.Eventual {
		drain = eventualDrain
	}
	collected := s.collectOne(ctx, payload.ProjectID, drain, inJob)
	we.Set("collection", collected.fields())
	if collected.collection.Result.Failing() {
		we.Err("collection.error", errors.Join(fmt.Errorf("collection of %s: %s", payload.ProjectID, collected.collection.Result), collected.collection.Reason))
	}
	return nil
}
