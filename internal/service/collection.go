package service

import (
	"bufio"
	"bytes"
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
	// eventualDrain bounds an eventual window's wait: the longest budget of a hold as configured,
	// a push's duration until the origin's fetch steps (W5b) bring a longer one.
	eventualDrain = PushDuration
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
	free, err := l.free()
	if err != nil {
		return nil, err
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if free <= l.reserved+size {
		return nil, fmt.Errorf("%w: %d bytes free, %d reserved, %d asked", model.ErrNoRoom, free, l.reserved, size)
	}
	l.reserved += size
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mutex.Lock()
			defer l.mutex.Unlock()
			l.reserved -= size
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

// collectionState is what the passes know of one repository: how many passes in a row found it
// busy, how its last attempt ended and since when its collection fails.
type collectionState struct {
	busy         int
	last         model.CollectionResult
	failingSince time.Time
}

// collections is the state of every repository's collection, kept in memory: a restart begins
// counting busy passes anew, which only delays an eventual window.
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

// record notes a repository's attempt.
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
	state.last = result
	switch {
	case result == model.CollectionBusy:
		state.busy++
	case result != model.CollectionNotReached:
		state.busy = 0
	}
	switch {
	case result == model.CollectionCollected:
		state.failingSince = time.Time{}
	case result.Failing() && state.failingSince.IsZero():
		state.failingSince = now
	}
}

// oldestFailing is the age of the oldest repository whose last attempt failed.
func (c *collections) oldestFailing(now time.Time) time.Duration {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	var oldest time.Duration
	for _, state := range c.states {
		if state.last.Failing() && !state.failingSince.IsZero() {
			oldest = max(oldest, now.Sub(state.failingSince))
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
	return fields
}

// collectStep collects the repositories a pass has time for, oldest collection first (B117): a
// window starts only when the pass's time left covers its drain and its bound; one that never fits
// a pass, or an eventual one, is requested as a job of its own, and one longer than 10 minutes only
// after the daily pass.
func (s *HousekeepingService) collectStep(ctx context.Context, report *passReport, daily bool) error {
	projects, err := s.remote.Projects()
	if err != nil {
		return err
	}
	slices.SortStableFunc(projects, func(a, b uuid.UUID) int {
		return s.remote.CollectedAt(a).Compare(s.remote.CollectedAt(b))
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
		eventual := s.collections.state(project).busy >= eventualAfter
		switch {
		case (eventual || need > longWindow) && !daily:
			s.notReached(project, report)
			notReached++
		case eventual || need > passLimit-measureReserve:
			if err := s.record.RequestCollection(ctx, project, eventual); err != nil {
				report.failures = append(report.failures, err)
			}
			report.collectionJobs++
		case ctx.Err() != nil || (bounded && time.Until(deadline) < need):
			s.notReached(project, report)
			notReached++
		default:
			report.collections = append(report.collections, s.collectOne(ctx, project, collectionDrain))
		}
	}
	s.collectionMetrics.notReached.Set(float64(notReached))
	return nil
}

// notReached records a repository the pass had no time for.
func (s *HousekeepingService) notReached(project uuid.UUID, report *passReport) {
	collection := model.Collection{Result: model.CollectionNotReached}
	s.collections.record(project, collection.Result, s.now())
	s.collectionMetrics.collections.WithLabelValues(string(collection.Result)).Inc()
	report.collections = append(report.collections, collectionReport{project: project, collection: collection})
}

// collectOne runs one repository's window with drain and records it.
func (s *HousekeepingService) collectOne(ctx context.Context, project uuid.UUID, drain time.Duration) collectionReport {
	collection := s.remote.Collect(ctx, project, model.CollectOptions{Drain: drain, Bound: windowBound, Admit: s.room.AdmitWindow})
	s.collections.record(project, collection.Result, s.now())
	s.collectionMetrics.collections.WithLabelValues(string(collection.Result)).Inc()
	s.collectionMetrics.window.WithLabelValues(string(collection.Result)).Observe((collection.Drain + collection.Window).Seconds())
	if collection.Result == model.CollectionCollected && collection.Before.PackBytes > collection.After.PackBytes {
		s.collectionMetrics.freed.Add(float64(collection.Before.PackBytes - collection.After.PackBytes))
	}
	return collectionReport{project: project, collection: collection}
}

// Collect runs a window of its own for one repository (B117): one that never fits a pass, or an
// eventual one after 3 busy passes, which waits for the holds in flight up to eventualDrain. Its
// budget is its drain and its bound; a window that still finds the repository busy records it, and
// the alert on the oldest failing repository names it.
func (s *HousekeepingService) Collect(ctx context.Context, payload model.CollectionPayload) error {
	we := wideevent.FromContext(ctx)
	drain := collectionDrain
	if payload.Eventual {
		drain = eventualDrain
	}
	packBytes, err := s.remote.PackBytes(payload.ProjectID)
	if err != nil {
		return err
	}
	bounded, cancel := context.WithTimeout(ctx, drain+windowBound(packBytes))
	defer cancel()
	collected := s.collectOne(bounded, payload.ProjectID, drain)
	we.Set("collection", collected.fields())
	if collected.collection.Result.Failing() {
		we.Err("collection.error", errors.Join(fmt.Errorf("collection of %s: %s", payload.ProjectID, collected.collection.Result), collected.collection.Reason))
	}
	return nil
}
