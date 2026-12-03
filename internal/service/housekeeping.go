package service

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// HousekeepingRecord is what housekeeping reads and writes in the record (B75).
type HousekeepingRecord interface {
	MarkPruned(ctx context.Context, retention time.Duration, maximum int) ([]model.PrunedRun, error)
	RunFiles(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]model.RunFiles, error)
	ExistingProjects(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]bool, error)
	OldestRetainedAge(ctx context.Context) (time.Duration, bool, error)
	RunTree(ctx context.Context, id uuid.UUID) (string, error)
	RequestPass(ctx context.Context) (uuid.UUID, error)
}

// HousekeepingRemote is what housekeeping does to the projects' repositories (B75).
type HousekeepingRemote interface {
	Projects() ([]uuid.UUID, error)
	RunRefs(ctx context.Context, project uuid.UUID) ([]uuid.UUID, error)
	DeleteRunRefs(ctx context.Context, project uuid.UUID, runs []uuid.UUID) error
	ExpireRetired(ctx context.Context, project uuid.UUID, before time.Time) (int, error)
	Collect(ctx context.Context, project uuid.UUID, expire time.Time) (int64, error)
	BrokenRefs(ctx context.Context, project uuid.UUID) ([]model.BrokenRef, error)
	RewriteBase(ctx context.Context, project uuid.UUID, broken model.BrokenRef, tree string) error
	DropRef(ctx context.Context, project uuid.UUID, broken model.BrokenRef) error
	Consolidate(ctx context.Context, project uuid.UUID) error
}

// The bounds of one pass (B75): the runs it marks per transaction and in all, and its time. A
// pass that reaches one stops; the next pass continues with what is left, the oldest first.
const (
	pruneBatch        = 100
	maximumPrunedRuns = 10000
	// passLimit bounds a whole pass, its measuring included; the steps before the measuring
	// leave measureReserve of it.
	passLimit      = 30 * time.Minute
	measureReserve = 2 * time.Minute
	// collectTimeout bounds one repository's git gc.
	collectTimeout = 10 * time.Minute
	// recordBatch is how many ids one read of the record names.
	recordBatch = 1000
	// RetiredBaseLife is how long a retired base ref stays (B68, B75): longer than any push that
	// may lean on it lives (PushDuration, B66), with a margin; git's prune grace adds to it.
	RetiredBaseLife = 2 * time.Hour
)

// The results of a pass, the closed label set of its duration.
const (
	passCompleted = "completed"
	passLimited   = "limited"
	passPartial   = "partial"
	passFailed    = "failed"
	passStopped   = "stopped"
)

// HousekeepingService keeps the data directory bounded (B75): it takes the files and run refs
// of runs that ended longer ago than the retention, removes what nothing in the record owns,
// expires retired base refs, and has git pack and prune each project's repository. The record's
// rows stay.
type HousekeepingService struct {
	record     HousekeepingRecord
	remote     HousekeepingRemote
	sandboxes  Sandboxes
	executions *ExecutionService
	logs       *runlog.Logs
	reconciled func(ctx context.Context) error
	data       string
	retention  time.Duration
	grace      time.Duration
	now        func() time.Time
	remover    remover
	metrics    *housekeepingMetrics
}

// HousekeepingServiceOptions are the dependencies of a HousekeepingService. Every field but Now
// and BeforeOpen is required: DataDirectory is absolute, Retention and PruneGrace are positive,
// Reconciled is the dispatcher's AwaitReconciled (a pass waits for it, B66). Now is the clock of
// the prune grace and of retired base refs, BeforeOpen a test's seam between the inspection and
// the opening of a directory it removes; nil for the real ones. The retention is the database's
// clock (B75).
type HousekeepingServiceOptions struct {
	Record           HousekeepingRecord
	Remote           HousekeepingRemote
	Sandboxes        Sandboxes
	ExecutionService *ExecutionService
	Logs             *runlog.Logs
	Reconciled       func(ctx context.Context) error
	DataDirectory    string
	Retention        time.Duration
	PruneGrace       time.Duration
	Registerer       prometheus.Registerer
	Namespace        string
	Now              func() time.Time
	BeforeOpen       func(name string)
}

// NewHousekeepingService fails without a dependency or when its metrics are registered already.
func NewHousekeepingService(options *HousekeepingServiceOptions) (*HousekeepingService, error) {
	if options == nil || options.Record == nil || options.Remote == nil || options.Sandboxes == nil || options.ExecutionService == nil || options.Logs == nil ||
		options.Reconciled == nil || !filepath.IsAbs(options.DataDirectory) || options.Retention <= 0 || options.PruneGrace <= 0 || options.Registerer == nil {
		return nil, errors.New("housekeeping service: Record, Remote, Sandboxes, ExecutionService, Logs, Reconciled, an absolute DataDirectory, " +
			"a positive Retention and PruneGrace and the Registerer are required")
	}
	service := &HousekeepingService{
		record: options.Record, remote: options.Remote, sandboxes: options.Sandboxes, executions: options.ExecutionService, logs: options.Logs,
		reconciled: options.Reconciled, data: options.DataDirectory, retention: options.Retention, grace: options.PruneGrace, now: options.Now,
		remover: remover{beforeOpen: options.BeforeOpen},
	}
	if service.now == nil {
		service.now = time.Now
	}
	metrics, err := newHousekeepingMetrics(options.Registerer, options.Namespace)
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
// what it did on the wide event of ctx and in the metrics. The whole pass, its measuring
// included, is bounded by passLimit; a pass that reaches it stops without an error, and the next
// one continues. A part that failed (one repository, one directory) does not stop the others; the
// pass then answers their failures, so the job tries again. Every step is idempotent, so a pass
// that stopped anywhere (a crash, a stop of the server) is completed by the next one.
func (s *HousekeepingService) Pass(ctx context.Context) error {
	we := wideevent.FromContext(ctx)
	if err := s.reconciled(ctx); err != nil {
		return fmt.Errorf("housekeeping waited for the reconciliation: %w", err)
	}
	started := s.now()
	report := newPassReport()
	bounded, cancel := context.WithTimeout(ctx, passLimit)
	defer cancel()
	stepping, stopStepping := context.WithTimeout(bounded, passLimit-measureReserve)
	err := s.run(stepping, report)
	stopStepping()
	report.failures = append(report.failures, s.measure(bounded, report))
	result := passCompleted
	failure := errors.Join(report.failures...)
	switch {
	case ctx.Err() != nil:
		result, err = passStopped, ctx.Err()
	case errors.Is(err, context.DeadlineExceeded):
		result, err = passLimited, nil
	case err != nil:
		result = passFailed
	case failure != nil:
		result, err = passPartial, failure
	}
	duration := s.now().Sub(started)
	s.metrics.observe(report, result, duration)
	report.record(we, result, duration)
	if failure != nil {
		we.Err("housekeeping.error", failure)
	}
	return err
}

// run runs the steps in order: mark, then remove what the marks and the record say, then the
// refs and git, then the caches.
func (s *HousekeepingService) run(ctx context.Context, report *passReport) error {
	data, err := os.OpenRoot(s.data)
	if err != nil {
		return fmt.Errorf("open the data directory: %w", err)
	}
	defer func() { _ = data.Close() }() // a directory handle
	if err := s.markPruned(ctx, report); err != nil {
		return err
	}
	if err := s.sweepRuns(ctx, data, report); err != nil {
		return err
	}
	if err := s.collect(ctx, report); err != nil {
		return err
	}
	return s.sweepCaches(ctx, data, report)
}

// markPruned marks the runs that ended longer ago than the retention, in batches, before
// anything of theirs is removed (B75), and ends the followers of their logs: a marked run never
// serves its log again, and the sweep after it, this pass's or the next one's, removes the files.
// A crash between the two leaves files that the next sweep removes, never a run that lacks its
// files without saying so.
func (s *HousekeepingService) markPruned(ctx context.Context, report *passReport) error {
	for report.marked < maximumPrunedRuns {
		marked, err := s.record.MarkPruned(ctx, s.retention, min(pruneBatch, maximumPrunedRuns-report.marked))
		if err != nil {
			return err
		}
		if len(marked) == 0 {
			return nil
		}
		for _, run := range marked {
			s.logs.Prune(run.ID)
		}
		report.marked += len(marked)
	}
	return nil
}

// The directories of the data directory housekeeping works in.
const (
	runsDirectory       = "runs"
	cachesDirectory     = "cache"
	repositoryDirectory = "git"
	workspaceDirectory  = "workspace"
)

// sweepRuns decides every directory runs/<run id>/ by what the record says of its run
// (model.RunDirectory.Decide) and removes what goes. A run executing here or with a container
// of this installation may be in use; while the runtime cannot be asked, every run may. A link
// or a file in place of a run's directory is never the server's and goes itself.
func (s *HousekeepingService) sweepRuns(ctx context.Context, data *os.Root, report *passReport) error {
	runs, _, err := s.remover.openDirectory(data, runsDirectory)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = runs.Close() }() // a directory handle
	ids, err := directoryIDs(runs)
	if err != nil {
		return err
	}
	sweep := &runSweep{runs: runs, inUse: s.runsInUse(ctx, report), report: report}
	for batch := range slices.Chunk(ids, recordBatch) {
		sweep.records, err = s.record.RunFiles(ctx, batch)
		if err != nil {
			return err
		}
		for _, id := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			s.sweepRun(ctx, sweep, id)
		}
	}
	return nil
}

// runSweep is one sweep of runs/: its handle, the record's runs of the batch at hand, the runs in
// use (nil: every run may be) and the pass's report.
type runSweep struct {
	runs    *os.Root
	records map[uuid.UUID]model.RunFiles
	inUse   map[uuid.UUID]bool
	report  *passReport
}

// sweepRun decides and removes the directory of one run.
func (s *HousekeepingService) sweepRun(ctx context.Context, sweep *runSweep, id uuid.UUID) {
	name, report := id.String(), sweep.report
	directory, _, err := s.remover.openDirectory(sweep.runs, name)
	switch {
	case errors.Is(err, errNotADirectory):
		report.remove(ctx, s.remover, sweep.runs, name, model.RemovedOrphan)
		return
	case err != nil:
		report.failures = append(report.failures, err)
		return
	}
	found := model.RunDirectory{InUse: sweep.inUse == nil || sweep.inUse[id]}
	if record, known := sweep.records[id]; known {
		found.Record = &record
	}
	if information, err := directory.Lstat(workspaceDirectory); err == nil && information.IsDir() {
		found.HasWorkspace = true
	}
	action, kind := found.Decide()
	switch action {
	case model.RemoveDirectory:
		s.logs.Prune(id)
		report.remove(ctx, s.remover, sweep.runs, name, kind)
	case model.RemoveWorkspaceOnly:
		report.remove(ctx, s.remover, directory, workspaceDirectory, kind)
	case model.KeepDirectory:
	}
	if err := directory.Close(); err != nil {
		report.failures = append(report.failures, err)
	}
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
	for _, run := range s.executions.Executing() {
		inUse[run] = true
	}
	return inUse
}

// collect deletes, in every project's repository, the run refs that model.RefAction lets go and
// the retired base refs older than RetiredBaseLife, then has git pack and prune it with the grace
// period (B75). The repositories collected longest ago come first. A repository another process
// collects, or in which a pin is being written, is left for the next pass.
func (s *HousekeepingService) collect(ctx context.Context, report *passReport) error {
	projects, err := s.remote.Projects()
	if err != nil {
		return err
	}
	for _, project := range projects {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.deleteRefs(ctx, project, report); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			report.failures = append(report.failures, fmt.Errorf("refs of project %s: %w", project, err))
			continue
		}
		collecting, cancel := context.WithTimeout(ctx, collectTimeout)
		freed, err := s.remote.Collect(collecting, project, s.now().Add(-s.grace))
		cancel()
		// A repack that read the objects' times before an accept wrote a base it already held drops
		// that base: it is written again at once, or the ref goes, so the next collection runs.
		if repairError := s.repairRefs(ctx, project, report); repairError != nil {
			report.failures = append(report.failures, fmt.Errorf("refs of project %s: %w", project, repairError))
		}
		switch {
		case errors.Is(err, model.ErrInterrupted):
			report.busy++
			report.interrupted++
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

// deleteRefs deletes the run refs of the project's repository that model.RefAction lets go, and
// the retired base refs no push can lean on any more.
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
			if remove, kind := model.RefAction(run, record, s.now()); remove {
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
	retired, err := s.remote.ExpireRetired(ctx, project, s.now().Add(-RetiredBaseLife))
	report.counts[model.RemovedRef] += retired
	if err != nil {
		return err
	}
	// A repository with a ref that names a missing object cannot be collected.
	return s.repairRefs(ctx, project, report)
}

// repairRefs mends the base, retired base and pin refs whose objects are missing: a base is
// written again from its run's tree (P(T) is the tree's alone, B67), a ref that cannot be mended
// goes (a pin's run is errored when it checks its commit out, B69).
func (s *HousekeepingService) repairRefs(ctx context.Context, project uuid.UUID, report *passReport) error {
	broken, err := s.remote.BrokenRefs(ctx, project)
	if err != nil {
		return err
	}
	for _, ref := range broken {
		mended, err := s.rewriteBase(ctx, project, ref)
		if err != nil {
			return err
		}
		if mended {
			report.repaired++
			continue
		}
		if err := s.remote.DropRef(ctx, project, ref); err != nil {
			return err
		}
		report.counts[model.RemovedRef]++
		report.dropped++
	}
	return nil
}

// rewriteBase writes a broken base's P(T) again from its run's tree, and says whether it did.
func (s *HousekeepingService) rewriteBase(ctx context.Context, project uuid.UUID, ref model.BrokenRef) (bool, error) {
	if !ref.Base || ref.Run == uuid.Nil {
		return false, nil
	}
	tree, err := s.record.RunTree(ctx, ref.Run)
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	err = s.remote.RewriteBase(ctx, project, ref, tree)
	if errors.Is(err, model.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Consolidate merges the packs of the project's repository (B75), a unit of work of the
// housekeeping queue; a repository a collection or another consolidation holds is left to it.
func (s *HousekeepingService) Consolidate(ctx context.Context, project uuid.UUID) error {
	we := wideevent.FromContext(ctx)
	we.UUID("project.id", project)
	if err := s.reconciled(ctx); err != nil {
		return fmt.Errorf("housekeeping waited for the reconciliation: %w", err)
	}
	consolidating, cancel := context.WithTimeout(ctx, collectTimeout)
	defer cancel()
	err := s.remote.Consolidate(consolidating, project)
	if errors.Is(err, model.ErrConflict) {
		we.String("housekeeping.consolidation", "busy")
		return nil
	}
	if err != nil {
		return err
	}
	we.String("housekeeping.consolidation", "done")
	return nil
}

// sweepCaches removes the cache directories of projects the record does not hold.
func (s *HousekeepingService) sweepCaches(ctx context.Context, data *os.Root, report *passReport) error {
	caches, _, err := s.remover.openDirectory(data, cachesDirectory)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = caches.Close() }() // a directory handle
	ids, err := directoryIDs(caches)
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
				report.remove(ctx, s.remover, caches, id.String(), model.RemovedCache)
			}
		}
	}
	return nil
}

// measure records the sizes of git/, runs/ and cache/ and the age of the oldest run whose files
// are kept, within what is left of the pass's time.
func (s *HousekeepingService) measure(ctx context.Context, report *passReport) error {
	data, err := os.OpenRoot(s.data)
	if err != nil {
		return fmt.Errorf("open the data directory: %w", err)
	}
	defer func() { _ = data.Close() }() // a directory handle
	var failures []error
	for kind, name := range map[model.DataKind]string{model.DataGit: repositoryDirectory, model.DataRuns: runsDirectory, model.DataCache: cachesDirectory} {
		measured, err := size(ctx, data, name)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		report.sizes[kind] = measured
	}
	age, found, err := s.record.OldestRetainedAge(ctx)
	if err != nil {
		failures = append(failures, err)
	} else {
		report.oldestAge, report.oldestKnown, report.oldestFound = age, true, found
	}
	return errors.Join(failures...)
}

// directoryIDs answers the entries of directory whose names are run or project ids, as the
// server writes them; anything else is never touched.
func directoryIDs(directory *os.Root) ([]uuid.UUID, error) {
	listing, err := directory.Open(".")
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	names, err := listing.Readdirnames(-1)
	if err = errors.Join(err, listing.Close()); err != nil {
		return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	var ids []uuid.UUID
	for _, name := range names {
		if id, err := uuid.Parse(name); err == nil && id.String() == name {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(left, right uuid.UUID) int { return slices.Compare(left[:], right[:]) })
	return ids, nil
}

// passReport is what one pass did, for its wide event and its metrics.
type passReport struct {
	counts      map[model.RemovedKind]int
	bytes       map[model.RemovedKind]int64
	sizes       map[model.DataKind]int64
	marked      int
	collected   int
	busy        int
	repaired    int
	dropped     int
	interrupted int
	oldestAge   time.Duration
	oldestFound bool
	oldestKnown bool
	failures    []error
}

func newPassReport() *passReport {
	return &passReport{counts: map[model.RemovedKind]int{}, bytes: map[model.RemovedKind]int64{}, sizes: map[model.DataKind]int64{}}
}

// remove removes the entry name of parent and counts it as kind; a failure is kept and the pass
// goes on.
func (r *passReport) remove(ctx context.Context, removing remover, parent *os.Root, name string, kind model.RemovedKind) {
	removed, err := removing.remove(ctx, parent, name)
	r.bytes[kind] += removed
	if err != nil {
		r.failures = append(r.failures, fmt.Errorf("remove %s of %s: %w", name, parent.Name(), err))
		return
	}
	r.counts[kind]++
}

// record writes the pass onto its wide event.
func (r *passReport) record(we *wideevent.Event, result string, duration time.Duration) {
	we.String("housekeeping.result", result).Duration("housekeeping.duration", duration).
		Int("housekeeping.marked", r.marked).Int("housekeeping.collected", r.collected).Int("housekeeping.collections_busy", r.busy).Int("housekeeping.collections_interrupted", r.interrupted).
		Int("housekeeping.refs_repaired", r.repaired).Int("housekeeping.refs_dropped", r.dropped)
	for _, kind := range model.RemovedKinds() {
		we.Int("housekeeping.removed."+string(kind), r.counts[kind]).Int64("housekeeping.removed_bytes."+string(kind), r.bytes[kind])
	}
	for _, kind := range model.DataKinds() {
		we.Int64("data_directory.bytes."+string(kind), r.sizes[kind])
	}
	if r.oldestFound {
		we.Duration("housekeeping.oldest_retained_age", r.oldestAge)
	}
}

// housekeepingMetrics are the metrics of the passes (B75): closed label sets only (MET-004).
type housekeepingMetrics struct {
	removed     *prometheus.CounterVec
	removedSize *prometheus.CounterVec
	duration    *prometheus.HistogramVec
	lastSuccess prometheus.Gauge
	dataSize    *prometheus.GaugeVec
	interrupted prometheus.Counter
	skipped     prometheus.Gauge
	mutex       sync.Mutex
	// oldestAge is the database's age of the oldest retained run when it was read, read at
	// oldestRead by the monotonic clock: the gauge adds the time since (B75: the database's
	// clock decides, the server's only measures how long ago it answered).
	oldestAge   time.Duration
	oldestRead  time.Time
	oldestFound bool
}

func newHousekeepingMetrics(registerer prometheus.Registerer, namespace string) (*housekeepingMetrics, error) {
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
			Help:    "Duration of a housekeeping pass, by result: completed, limited (it reached its bound), partial (a part failed), failed, stopped.",
			Buckets: []float64{1, 5, 15, 60, 300, 900, 1800, 3600},
		}, []string{"result"}),
		lastSuccess: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "last_success_timestamp_seconds",
			Help: "When the last housekeeping pass completed or reached its bound without a failure, as a Unix time; 0 before the first.",
		}),
		interrupted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "collections_interrupted_total",
			Help: "Collections a pin of a run with ref stopped (B75).",
		}),
		skipped: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "repositories_skipped",
			Help: "Repositories the last pass could not collect: another collection held them, or a pin stopped theirs.",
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
		Help: "Age of the end of the oldest run whose files are kept, by the database's clock at the last pass plus the time since; 0 without one.",
	}, metrics.oldestRetainedAge)
	for _, collector := range []prometheus.Collector{metrics.removed, metrics.removedSize, metrics.duration, metrics.lastSuccess, metrics.dataSize, metrics.interrupted, metrics.skipped, oldest} {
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
	m.interrupted.Add(float64(report.interrupted))
	m.skipped.Set(float64(report.busy))
	for kind, count := range report.counts {
		m.removed.WithLabelValues(string(kind)).Add(float64(count))
	}
	for kind, removed := range report.bytes {
		m.removedSize.WithLabelValues(string(kind)).Add(float64(removed))
	}
	for kind, measured := range report.sizes {
		m.dataSize.WithLabelValues(string(kind)).Set(float64(measured))
	}
	if report.oldestKnown {
		m.mutex.Lock()
		m.oldestAge, m.oldestRead, m.oldestFound = report.oldestAge, time.Now(), report.oldestFound
		m.mutex.Unlock()
	}
}

// oldestRetainedAge is the gauge's value: 0 without a retained run.
func (m *housekeepingMetrics) oldestRetainedAge() float64 {
	m.mutex.Lock()
	defer m.mutex.Unlock()
	if !m.oldestFound {
		return 0
	}
	return (m.oldestAge + time.Since(m.oldestRead)).Seconds()
}
