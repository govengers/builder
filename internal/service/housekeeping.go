package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
)

// HousekeepingRecord is what housekeeping reads and writes in the record (B75).
type HousekeepingRecord interface {
	MarkPruned(ctx context.Context, endedBefore time.Time, maximum int) ([]model.PrunedRun, error)
	RunFiles(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]model.RunFiles, error)
	ExistingProjects(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]bool, error)
	OldestRetainedEnd(ctx context.Context) (*time.Time, error)
	RequestPass(ctx context.Context) (uuid.UUID, error)
}

// HousekeepingRemote is what housekeeping does to the projects' repositories (B75).
type HousekeepingRemote interface {
	Projects() ([]uuid.UUID, error)
	RunRefs(ctx context.Context, project uuid.UUID) ([]uuid.UUID, error)
	DeleteRunRefs(ctx context.Context, project uuid.UUID, runs []uuid.UUID) error
	Collect(ctx context.Context, project uuid.UUID, expire time.Time) (int64, error)
}

// The bounds of one pass (B75): the runs it marks per transaction and in all, and its time. A
// pass that reaches one stops; the next pass continues with what is left, the oldest first.
const (
	pruneBatch        = 100
	maximumPrunedRuns = 10000
	passLimit         = 30 * time.Minute
	// collectTimeout bounds one repository's git gc.
	collectTimeout = 10 * time.Minute
	// measureTimeout bounds the measuring after a pass, which runs even when the pass hit its
	// limit.
	measureTimeout = 2 * time.Minute
	// recordBatch is how many ids one read of the record names.
	recordBatch = 1000
)

// The results of a pass, the closed label set of its duration.
const (
	passCompleted = "completed"
	passLimited   = "limited"
	passFailed    = "failed"
	passStopped   = "stopped"
)

// HousekeepingService keeps the data directory bounded (B75): it takes the files and accepted
// refs of runs that ended longer ago than the retention, removes what nothing in the record
// owns, and has git pack and prune each project's repository. The record's rows stay.
type HousekeepingService struct {
	record     HousekeepingRecord
	remote     HousekeepingRemote
	sandboxes  Sandboxes
	executions *ExecutionService
	reconciled func(ctx context.Context) error
	runs       string
	caches     string
	repository string
	retention  time.Duration
	grace      time.Duration
	now        func() time.Time
	metrics    *housekeepingMetrics
}

// HousekeepingServiceOptions are the dependencies of a HousekeepingService. Every field but Now
// is required: DataDirectory is absolute, Retention and PruneGrace are positive, Reconciled is
// the dispatcher's AwaitReconciled (a pass waits for it, B66). Now replaces the clock in tests.
type HousekeepingServiceOptions struct {
	Record           HousekeepingRecord
	Remote           HousekeepingRemote
	Sandboxes        Sandboxes
	ExecutionService *ExecutionService
	Reconciled       func(ctx context.Context) error
	DataDirectory    string
	Retention        time.Duration
	PruneGrace       time.Duration
	Registerer       prometheus.Registerer
	Namespace        string
	Now              func() time.Time
}

// NewHousekeepingService fails without a dependency or when its metrics are registered already.
func NewHousekeepingService(options *HousekeepingServiceOptions) (*HousekeepingService, error) {
	if options == nil || options.Record == nil || options.Remote == nil || options.Sandboxes == nil || options.ExecutionService == nil ||
		options.Reconciled == nil || !filepath.IsAbs(options.DataDirectory) || options.Retention <= 0 || options.PruneGrace <= 0 || options.Registerer == nil {
		return nil, errors.New("housekeeping service: Record, Remote, Sandboxes, ExecutionService, Reconciled, an absolute DataDirectory, " +
			"a positive Retention and PruneGrace and the Registerer are required")
	}
	service := &HousekeepingService{
		record: options.Record, remote: options.Remote, sandboxes: options.Sandboxes, executions: options.ExecutionService,
		reconciled: options.Reconciled, runs: filepath.Join(options.DataDirectory, "runs"), caches: filepath.Join(options.DataDirectory, "cache"),
		repository: filepath.Join(options.DataDirectory, "git"), retention: options.Retention, grace: options.PruneGrace, now: options.Now,
	}
	if service.now == nil {
		service.now = time.Now
	}
	metrics, err := newHousekeepingMetrics(options.Registerer, options.Namespace, service.now)
	if err != nil {
		return nil, err
	}
	service.metrics = metrics
	return service, nil
}

// RequestPass asks for a pass, which a housekeeping worker starts (B75); a pass that waits to
// start already takes the request. It answers the pass's job id.
func (s *HousekeepingService) RequestPass(ctx context.Context) (uuid.UUID, error) {
	return s.record.RequestPass(ctx)
}

// Pass runs one housekeeping pass, after the dispatcher's reconciliation (B66, B75), and records
// what it did on the wide event of ctx and in the metrics. It is bounded by passLimit; a pass that
// reaches it stops without an error, and the next one continues. Every step is idempotent, so a
// pass that stopped anywhere (a crash, a stop of the server) is completed by the next one.
func (s *HousekeepingService) Pass(ctx context.Context) error {
	we := wideevent.FromContext(ctx)
	if err := s.reconciled(ctx); err != nil {
		return fmt.Errorf("housekeeping waited for the reconciliation: %w", err)
	}
	started := s.now()
	report := newPassReport()
	bounded, cancel := context.WithTimeout(ctx, passLimit)
	err := s.run(bounded, report)
	cancel()
	// The sizes are measured also when the pass reached its limit, on a bound of their own; a
	// stopping server ends them.
	measuring, stopMeasuring := context.WithTimeout(ctx, measureTimeout)
	report.failures = append(report.failures, s.measure(measuring, report))
	stopMeasuring()
	result := passCompleted
	switch {
	case ctx.Err() != nil:
		result = passStopped
	case errors.Is(err, context.DeadlineExceeded):
		result, err = passLimited, nil
	case err != nil:
		result = passFailed
	}
	duration := s.now().Sub(started)
	s.metrics.observe(report, result, duration)
	report.record(we, result, duration)
	if err != nil {
		return err
	}
	if failure := errors.Join(report.failures...); failure != nil {
		// A part that failed (one repository, one directory) does not fail the pass: the next pass
		// tries it again, and every other part did its work.
		we.Err("housekeeping.error", failure).Bool("degraded", true)
	}
	return ctx.Err()
}

// run runs the steps in order: mark, then remove what the marks and the record say, then the
// refs and git, then the caches.
func (s *HousekeepingService) run(ctx context.Context, report *passReport) error {
	if err := s.markPruned(ctx, report); err != nil {
		return err
	}
	if err := s.sweepRuns(ctx, report); err != nil {
		return err
	}
	if err := s.collect(ctx, report); err != nil {
		return err
	}
	return s.sweepCaches(ctx, report)
}

// markPruned marks the runs that ended before the retention, in batches, before anything of
// theirs is removed (B75): a marked run never serves its log again, and the sweep after it, this
// pass's or the next one's, removes the files. A crash between the two leaves files that the
// next sweep removes, never a run that lacks its files without saying so.
func (s *HousekeepingService) markPruned(ctx context.Context, report *passReport) error {
	endedBefore := s.now().Add(-s.retention)
	for report.marked < maximumPrunedRuns {
		marked, err := s.record.MarkPruned(ctx, endedBefore, min(pruneBatch, maximumPrunedRuns-report.marked))
		if err != nil {
			return err
		}
		if len(marked) == 0 {
			return nil
		}
		report.marked += len(marked)
	}
	return nil
}

// sweepRuns decides every directory runs/<run id>/ by what the record says of its run
// (model.RunDirectory.Decide) and removes what goes. A run executing here or with a container
// of this installation is in use; while the runtime cannot be asked, every run with a record is.
func (s *HousekeepingService) sweepRuns(ctx context.Context, report *passReport) error {
	ids, err := directoryIDs(s.runs)
	if err != nil {
		return err
	}
	inUse := s.runsInUse(ctx, report)
	for batch := range slices.Chunk(ids, recordBatch) {
		records, err := s.record.RunFiles(ctx, batch)
		if err != nil {
			return err
		}
		for _, id := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			directory := RunDirectoryOf(s.runs, id, records, inUse)
			action, kind := directory.Decide()
			switch action {
			case model.RemoveDirectory:
				report.remove(ctx, kind, s.runs, id.String())
			case model.RemoveWorkspaceOnly:
				report.remove(ctx, kind, filepath.Join(s.runs, id.String()), workspaceDirectory)
			case model.KeepDirectory:
			}
		}
	}
	return nil
}

// workspaceDirectory is the name of a run's workspace in its directory.
const workspaceDirectory = "workspace"

// RunDirectoryOf is what housekeeping knows of the directory of run id under runs: its record,
// whether it holds a workspace, whether the run is in use (inUse nil: every run is).
func RunDirectoryOf(runs string, id uuid.UUID, records map[uuid.UUID]model.RunFiles, inUse map[uuid.UUID]bool) model.RunDirectory {
	directory := model.RunDirectory{InUse: inUse == nil || inUse[id]}
	if record, found := records[id]; found {
		directory.Record = &record
	}
	if information, err := os.Lstat(filepath.Join(runs, id.String(), workspaceDirectory)); err == nil && information.IsDir() {
		directory.HasWorkspace = true
	}
	return directory
}

// runsInUse answers the runs this server executes and those of which a container of this
// installation exists (whatever its state: the executor's own removal may still be at it), or
// nil while the runtime cannot be asked.
func (s *HousekeepingService) runsInUse(ctx context.Context, report *passReport) map[uuid.UUID]bool {
	leftovers, err := s.sandboxes.Leftovers(ctx)
	if err != nil {
		report.failures = append(report.failures, fmt.Errorf("ask the runtime for the containers of runs: %w", err))
		return nil
	}
	inUse := map[uuid.UUID]bool{}
	for _, leftover := range leftovers {
		inUse[leftover.Run] = true
	}
	// Executing after Leftovers: a run that starts in between is already in the listing of
	// runs/ only if it had a directory, and then it is executing now.
	for _, run := range s.executions.Executing() {
		inUse[run] = true
	}
	return inUse
}

// collect deletes, in every project's repository, the refs of runs whose files are taken and of
// runs the record does not know, then has git pack and prune it with the grace period (B75).
// The repositories collected longest ago come first. A repository another process collects is
// left to it.
func (s *HousekeepingService) collect(ctx context.Context, report *passReport) error {
	projects, err := s.remote.Projects()
	if err != nil {
		return err
	}
	expire := s.now().Add(-s.grace)
	for _, project := range projects {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.deleteRefs(ctx, project, report); err != nil {
			report.failures = append(report.failures, fmt.Errorf("refs of project %s: %w", project, err))
			continue
		}
		collecting, cancel := context.WithTimeout(ctx, collectTimeout)
		freed, err := s.remote.Collect(collecting, project, expire)
		cancel()
		switch {
		case errors.Is(err, model.ErrConflict):
			report.busy++
		case err != nil:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			report.failures = append(report.failures, fmt.Errorf("collect project %s: %w", project, err))
		default:
			report.collected++
			report.bytes[model.RemovedRef] += freed
		}
	}
	return nil
}

// deleteRefs deletes the run refs of the project's repository that model.RefAction lets go.
func (s *HousekeepingService) deleteRefs(ctx context.Context, project uuid.UUID, report *passReport) error {
	runs, err := s.remote.RunRefs(ctx, project)
	if err != nil {
		return err
	}
	var deleted []uuid.UUID
	kinds := map[uuid.UUID]model.RemovedKind{}
	for batch := range slices.Chunk(runs, recordBatch) {
		records, err := s.record.RunFiles(ctx, batch)
		if err != nil {
			return err
		}
		for _, run := range batch {
			var record *model.RunFiles
			if found, known := records[run]; known {
				record = &found
			}
			if remove, kind := model.RefAction(record); remove {
				deleted = append(deleted, run)
				kinds[run] = kind
			}
		}
	}
	if err := s.remote.DeleteRunRefs(ctx, project, deleted); err != nil {
		return err
	}
	for _, run := range deleted {
		report.counts[kinds[run]]++
	}
	return nil
}

// sweepCaches removes the cache directories of projects the record does not hold.
func (s *HousekeepingService) sweepCaches(ctx context.Context, report *passReport) error {
	ids, err := directoryIDs(s.caches)
	if err != nil {
		return err
	}
	for batch := range slices.Chunk(ids, recordBatch) {
		existing, err := s.record.ExistingProjects(ctx, batch)
		if err != nil {
			return err
		}
		for _, id := range batch {
			if !existing[id] {
				report.remove(ctx, model.RemovedCache, s.caches, id.String())
			}
		}
	}
	return nil
}

// measure records the sizes of git/, runs/ and cache/ and the end of the oldest run whose files
// are kept.
func (s *HousekeepingService) measure(ctx context.Context, report *passReport) error {
	var failures []error
	for kind, path := range map[model.DataKind]string{model.DataGit: s.repository, model.DataRuns: s.runs, model.DataCache: s.caches} {
		size, err := directoryBytes(ctx, path)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		report.sizes[kind] = size
	}
	oldest, err := s.record.OldestRetainedEnd(ctx)
	if err != nil {
		failures = append(failures, err)
	} else {
		report.oldest, report.oldestKnown = oldest, true
	}
	return errors.Join(failures...)
}

// directoryIDs answers the entries of directory whose names are run or project ids, as the
// server writes them; anything else is never touched. A missing directory has none.
func directoryIDs(directory string) ([]uuid.UUID, error) {
	entries, err := os.ReadDir(directory)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", directory, err)
	}
	var ids []uuid.UUID
	for _, entry := range entries {
		if id, err := uuid.Parse(entry.Name()); err == nil && id.String() == entry.Name() {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// removeEntry removes parent/name, a name housekeeping built from an id, after checking that it
// lies directly in parent: the size it held, without following a link (a workspace is what a
// sandbox wrote), and then the entry itself (removeTree, which never follows a link either).
func removeEntry(ctx context.Context, parent, name string) (int64, error) {
	path := filepath.Join(parent, name)
	if filepath.Dir(path) != filepath.Clean(parent) || strings.ContainsRune(name, filepath.Separator) {
		return 0, fmt.Errorf("refuse to remove %s: not an entry of %s", path, parent)
	}
	size, err := directoryBytes(ctx, path)
	if err != nil {
		return 0, err
	}
	return size, removeTree(path)
}

// directoryBytes adds up the sizes of the regular files under path, links not followed; a
// missing path holds none.
func directoryBytes(ctx context.Context, path string) (int64, error) {
	var total int64
	err := filepath.WalkDir(path, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			if information, err := entry.Info(); err == nil {
				total += information.Size()
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("measure %s: %w", path, err)
	}
	return total, nil
}

// passReport is what one pass did, for its wide event and its metrics.
type passReport struct {
	counts      map[model.RemovedKind]int
	bytes       map[model.RemovedKind]int64
	sizes       map[model.DataKind]int64
	marked      int
	collected   int
	busy        int
	oldest      *time.Time
	oldestKnown bool
	failures    []error
}

func newPassReport() *passReport {
	return &passReport{counts: map[model.RemovedKind]int{}, bytes: map[model.RemovedKind]int64{}, sizes: map[model.DataKind]int64{}}
}

// remove removes parent/name and counts it as kind; a failure is kept and the pass goes on.
func (r *passReport) remove(ctx context.Context, kind model.RemovedKind, parent, name string) {
	size, err := removeEntry(ctx, parent, name)
	if err != nil {
		r.failures = append(r.failures, err)
		return
	}
	r.counts[kind]++
	r.bytes[kind] += size
}

// record writes the pass onto its wide event.
func (r *passReport) record(we *wideevent.Event, result string, duration time.Duration) {
	we.String("housekeeping.result", result).Duration("housekeeping.duration", duration).
		Int("housekeeping.marked", r.marked).Int("housekeeping.collected", r.collected).Int("housekeeping.collections_busy", r.busy)
	for _, kind := range model.RemovedKinds() {
		we.Int("housekeeping.removed."+string(kind), r.counts[kind]).Int64("housekeeping.removed_bytes."+string(kind), r.bytes[kind])
	}
	for _, kind := range model.DataKinds() {
		we.Int64("data_directory.bytes."+string(kind), r.sizes[kind])
	}
	if r.oldest != nil {
		we.Time("housekeeping.oldest_retained_end", *r.oldest)
	}
}

// housekeepingMetrics are the metrics of the passes (B75): closed label sets only (MET-004).
type housekeepingMetrics struct {
	removed     *prometheus.CounterVec
	removedSize *prometheus.CounterVec
	duration    *prometheus.HistogramVec
	lastSuccess prometheus.Gauge
	dataSize    *prometheus.GaugeVec
	mutex       sync.Mutex
	oldest      *time.Time
}

func newHousekeepingMetrics(registerer prometheus.Registerer, namespace string, now func() time.Time) (*housekeepingMetrics, error) {
	metrics := &housekeepingMetrics{
		removed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "removed_total",
			Help: "What housekeeping removed, by kind: log, workspace, ref, orphan, cache.",
		}, []string{"kind"}),
		removedSize: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "removed_bytes_total",
			Help: "Bytes housekeeping freed, by kind; ref is what git's collection freed.",
		}, []string{"kind"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "pass_duration_seconds",
			Help:    "Duration of a housekeeping pass, by result: completed, limited (it reached its bound), failed, stopped.",
			Buckets: []float64{1, 5, 15, 60, 300, 900, 1800, 3600},
		}, []string{"result"}),
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "last_success_timestamp_seconds",
			Help: "When the last housekeeping pass completed or reached its bound, as a Unix time; 0 before the first.",
		}),
		dataSize: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "data_directory", Name: "bytes",
			Help: "Bytes of the files of the data directory after the last housekeeping pass, by part: git, runs, cache.",
		}, []string{"kind"}),
	}
	for _, kind := range model.RemovedKinds() {
		metrics.removed.WithLabelValues(string(kind))
		metrics.removedSize.WithLabelValues(string(kind))
	}
	for _, kind := range model.DataKinds() {
		metrics.dataSize.WithLabelValues(string(kind))
	}
	oldest := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "housekeeping", Name: "oldest_retained_run_age_seconds",
		Help: "Age of the end of the oldest run whose files are kept, as of the last pass's reading; 0 without one.",
	}, func() float64 { return metrics.oldestAge(now()) })
	for _, collector := range []prometheus.Collector{metrics.removed, metrics.removedSize, metrics.duration, metrics.lastSuccess, metrics.dataSize, oldest} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("housekeeping service: register metrics: %w", err)
		}
	}
	return metrics, nil
}

// observe records a pass's result, what it removed and what it measured.
func (m *housekeepingMetrics) observe(report *passReport, result string, duration time.Duration) {
	m.duration.WithLabelValues(result).Observe(duration.Seconds())
	if result == passCompleted || result == passLimited {
		m.lastSuccess.SetToCurrentTime()
	}
	for kind, count := range report.counts {
		m.removed.WithLabelValues(string(kind)).Add(float64(count))
	}
	for kind, size := range report.bytes {
		m.removedSize.WithLabelValues(string(kind)).Add(float64(size))
	}
	for kind, size := range report.sizes {
		m.dataSize.WithLabelValues(string(kind)).Set(float64(size))
	}
	if report.oldestKnown {
		m.mutex.Lock()
		m.oldest = report.oldest
		m.mutex.Unlock()
	}
}

// oldestAge is the age of the oldest retained run's end at now, 0 without one.
func (m *housekeepingMetrics) oldestAge(now time.Time) float64 {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if m.oldest == nil {
		return 0
	}
	return max(0, now.Sub(*m.oldest).Seconds())
}
