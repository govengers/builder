package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// HousekeepingRecord is what housekeeping reads and writes in the record (B75).
type HousekeepingRecord interface {
	MarkPruned(ctx context.Context, retention time.Duration, maximum int, announce func(runs []uuid.UUID)) ([]model.PrunedRun, error)
	RunFiles(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]model.RunFiles, error)
	ExistingProjects(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]bool, error)
	OldestRetainedAge(ctx context.Context) (time.Duration, bool, error)
	MissingRunFiles(ctx context.Context) (bool, error)
	SettledMarks(ctx context.Context, runs []uuid.UUID, lockTimeout time.Duration) (map[uuid.UUID]bool, error)
	BackfillRunFiles(ctx context.Context, after uuid.UUID, maximum int) (uuid.UUID, int, error)
	RequestPass(ctx context.Context) (uuid.UUID, error)
	RequestCollection(ctx context.Context, project uuid.UUID, eventual bool) error
}

// PackSweeper removes the kept bodies of pushes that no standby replays any more (B167).
type PackSweeper interface {
	SweepPushedPacks(ctx context.Context, cut time.Time) (int64, error)
}

// pushedPackAge is how long a kept push stays once its run no longer waits or is queued.
const pushedPackAge = 2 * time.Hour

// SweepPushedPacks removes the kept bodies of pushes older than pushedPackAge whose run no longer
// waits or is queued, a job of its own (B167); without a record of pushes it does nothing.
func (s *HousekeepingService) SweepPushedPacks(ctx context.Context) error {
	if s.pushedPacks == nil {
		return nil
	}
	removed, err := s.pushedPacks.SweepPushedPacks(ctx, s.now().Add(-pushedPackAge))
	wideevent.FromContext(ctx).Int64("housekeeping.pushed_packs_removed", removed)
	return err
}

// BlobSweeper is what housekeeping's sweep of the files between agents asks (AgentBlobs, B144).
type BlobSweeper interface {
	DropEndedTransient(ctx context.Context) (int64, error)
	RemoveOverTotal(ctx context.Context, maximum int64) (model.BlobTrim, error)
	RemoveExpiredPartFiles(ctx context.Context, kept, preparing time.Duration) (model.BlobTrim, error)
	NamedBytes(ctx context.Context) (named, open int64, err error)
	Named(ctx context.Context, project uuid.UUID, hashes []string) (map[string]bool, error)
	Removing(project uuid.UUID, name string, remove func(gone func()))
}

// HousekeepingRemote is what housekeeping does to the projects' repositories (B75).
type HousekeepingRemote interface {
	Projects() ([]uuid.UUID, error)
	RunRefs(ctx context.Context, project uuid.UUID) ([]uuid.UUID, error)
	DeleteRunRefs(ctx context.Context, project uuid.UUID, runs []uuid.UUID) error
	RemoveStaleRefLocks(ctx context.Context, project uuid.UUID, within time.Duration) (git.StaleRefLocks, error)
	ExpireRetired(ctx context.Context, project uuid.UUID, before time.Time) (int, error)
	Consolidate(ctx context.Context, project uuid.UUID) error
	Collect(ctx context.Context, project uuid.UUID, options model.CollectOptions) model.Collection
	PackBytes(project uuid.UUID) (int64, error)
	CollectedAt(project uuid.UUID) time.Time
	UncollectedSince(project uuid.UUID) time.Time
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
	// consolidationTimeout bounds one repository's consolidation.
	consolidationTimeout = 10 * time.Minute
	// backfillBatch is how many runs one statement of the backfill of run_files reads.
	backfillBatch = 1000
	// recordBatch is how many ids one read of the record names.
	recordBatch = 1000
	// RetiredBaseLife is how long a retired base ref stays (B68, B75): longer than any push that
	// may lean on it lives (PushDuration, B66), with a margin.
	RetiredBaseLife = 2 * time.Hour
	// refsLockWait bounds a pass's wait for a repository's refs lock before it removes the stale
	// ref locks (B75): its writers hold it shared while one git runs (a push for its upload); a
	// repository still busy then is named and skipped, no failure.
	refsLockWait = 10 * time.Second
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
// expires retired base refs, consolidates a repository's packs when an accept asks, and collects
// the repositories' unreachable objects in exclusive windows (B117). The record's rows stay.
type HousekeepingService struct {
	blobs BlobSweeper
	// copies is told of every log removed, nil without standbys.
	copies interface{ FileRemoved(name string) }
	// blobsMaximum bounds the files between agents together, 0 for no bound (B144).
	blobsMaximum int64
	pushedPacks  PackSweeper // nil: none
	record       HousekeepingRecord
	remote       HousekeepingRemote
	sandboxes    Sandboxes
	executions   *ExecutionService
	logs         *runlog.Logs
	reconciled   func(ctx context.Context) error
	data         string
	retention    time.Duration
	// cacheBound bounds a project's image caches (boundImageCaches); beforeEviction is a test's
	// seam before an entry is looked at again under its claim.
	cacheBound     int64
	beforeEviction func(name string)
	// cacheSizes are the projects' image caches as measured last (imagecache.Sizes.FarUnder).
	cacheSizes imagecache.Sizes
	// serverExecutes: the caches of living projects are the server's own executor's (B70).
	serverExecutes bool
	now            func() time.Time
	// settleLockTimeout bounds a settlement's wait for a mark still committing.
	settleLockTimeout time.Duration
	remover           remover
	metrics           *housekeepingMetrics
	// room admits a collection's window (B117); collections knows how each repository's went.
	room              *RoomLedger
	collections       collections
	collectionMetrics *collectionMetrics
}

// HousekeepingServiceOptions are the dependencies of a HousekeepingService. Every field but Now,
// BeforeOpen and SettleLockTimeout is required: DataDirectory is absolute, Retention is positive, Reconciled is the
// dispatcher's AwaitReconciled (a pass waits for it, B66). Now is the clock of retired base refs
// and of orphan refs, BeforeOpen a test's seam between the inspection and the opening of a
// directory it removes; nil for the real ones. The retention is the database's clock (B75).
type HousekeepingServiceOptions struct {
	Record           HousekeepingRecord
	Remote           HousekeepingRemote
	Sandboxes        Sandboxes
	ExecutionService *ExecutionService
	Logs             *runlog.Logs
	Reconciled       func(ctx context.Context) error
	DataDirectory    string
	Retention        time.Duration
	// CacheProjectMaximumBytes bounds a project's image caches (B70); zero is 10 GiB.
	CacheProjectMaximumBytes int64
	// ServerExecutes says the server's own executor runs the sandboxes (EXECUTION=server): only
	// then are a living project's caches the server's to sweep and bound (B70); with agents, they
	// are the agents' (B90, B95).
	ServerExecutes bool
	Registerer     prometheus.Registerer
	Namespace      string
	Now            func() time.Time
	BeforeOpen     func(name string)
	// SettleLockTimeout bounds a settlement's wait for a mark still committing, 5 s when zero.
	SettleLockTimeout time.Duration
	// Room admits a collection's window (B117): the data volume's one ledger, built once in main,
	// in which the origin's fetches (W5b) reserve too (B112).
	Room *RoomLedger
	// Blobs sweeps the files between agents (B144).
	Blobs BlobSweeper
	// Copies, when set, is told of every log removed, by its runlog.Name, so that the standbys
	// drop theirs (B166).
	Copies interface{ FileRemoved(name string) }
	// BlobsMaximumBytes bounds the files between agents together: above it ended runs' files go
	// (B144). Zero is no bound.
	BlobsMaximumBytes int64
	// PushedPacks sweeps the kept bodies of pushes (B167); nil for none.
	PushedPacks PackSweeper
}

// NewHousekeepingService fails without a dependency or when its metrics are registered already.
func NewHousekeepingService(options *HousekeepingServiceOptions) (*HousekeepingService, error) {
	if options == nil || options.Record == nil || options.Remote == nil || (options.ServerExecutes && options.Sandboxes == nil) || options.ExecutionService == nil ||
		options.Logs == nil || options.Reconciled == nil || !filepath.IsAbs(options.DataDirectory) || options.Retention <= 0 || options.Registerer == nil || options.Room == nil || options.Blobs == nil {
		return nil, errors.New("housekeeping service: Record, Remote, Sandboxes (when the server executes), ExecutionService, Logs, Reconciled, an absolute DataDirectory, " +
			"a positive Retention, the Room, the Blobs and the Registerer are required")
	}
	service := &HousekeepingService{
		record: options.Record, remote: options.Remote, sandboxes: options.Sandboxes, executions: options.ExecutionService, logs: options.Logs,
		reconciled: options.Reconciled, data: options.DataDirectory, retention: options.Retention, now: options.Now, serverExecutes: options.ServerExecutes,
		cacheBound: cmp.Or(options.CacheProjectMaximumBytes, imagecache.DefaultProjectMaximumBytes),
		remover:    remover{beforeOpen: options.BeforeOpen}, blobs: options.Blobs, copies: options.Copies, blobsMaximum: options.BlobsMaximumBytes, pushedPacks: options.PushedPacks, settleLockTimeout: cmp.Or(options.SettleLockTimeout, defaultSettleLockTimeout),
	}
	if service.now == nil {
		service.now = time.Now
	}
	metrics, err := newHousekeepingMetrics(options.Registerer, options.Namespace)
	if err != nil {
		return nil, err
	}
	service.metrics = metrics
	service.room = options.Room
	if service.collectionMetrics, err = newCollectionMetrics(options.Registerer, options.Namespace, func() float64 {
		return service.oldestFailing().Seconds()
	}); err != nil {
		return nil, err
	}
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
	return s.PassOf(ctx, model.HousekeepingPass{})
}

// PassOf is Pass for a pass of the schedule (B75): a daily pass also starts the collection's
// windows longer than 10 minutes (B117).
func (s *HousekeepingService) PassOf(ctx context.Context, pass model.HousekeepingPass) error {
	we := wideevent.FromContext(ctx)
	if err := s.reconciled(ctx); err != nil {
		return fmt.Errorf("housekeeping waited for the reconciliation: %w", err)
	}
	started := s.now()
	report := newPassReport()
	bounded, cancel := context.WithTimeout(ctx, passLimit)
	defer cancel()
	stepping, stopStepping := context.WithTimeout(bounded, passLimit-measureReserve)
	err := s.run(stepping, report, pass.Daily)
	stopStepping()
	report.failures = append(report.failures, s.measure(bounded, report))
	result, err := classify(ctx, err, errors.Join(report.failures...))
	duration := s.now().Sub(started)
	s.metrics.observe(report, result, duration)
	report.record(we, result, duration)
	if err != nil {
		we.Err("housekeeping.error", err)
	}
	return err
}

// classify answers a pass's result and the error the job gets from how its steps ended (stepping)
// and the failures of its parts: a pass that reached its limit without a failure is a success,
// one with failures is partial whatever ended it, so the job tries again.
func classify(ctx context.Context, stepping, failures error) (string, error) {
	switch {
	case ctx.Err() != nil:
		return passStopped, ctx.Err()
	case stepping != nil && !errors.Is(stepping, context.DeadlineExceeded):
		return passFailed, errors.Join(stepping, failures)
	case failures != nil:
		return passPartial, failures
	case stepping != nil:
		return passLimited, nil //nolint:nilerr // the pass's own limit is no failure: the next pass continues
	default:
		return passCompleted, nil
	}
}

// run runs the steps in order: complete the record of the runs' ends, mark, then remove what the
// marks and the record say, then the refs, the caches and the files between agents.
func (s *HousekeepingService) run(ctx context.Context, report *passReport, daily bool) error {
	data, err := os.OpenRoot(s.data)
	if err != nil {
		return fmt.Errorf("open the data directory: %w", err)
	}
	defer func() { _ = data.Close() }() // a directory handle
	removing, err := s.remover.within(data)
	if err != nil {
		return err
	}
	defer func() { _ = removing.close() }() // a directory handle
	// What a pass that stopped left in the trash goes first.
	_, quarantined, err := removing.emptyTrash(ctx)
	report.quarantined += quarantined
	if err != nil {
		report.failures = append(report.failures, fmt.Errorf("empty the trash: %w", err))
	}
	// Prunes an earlier pass announced and could not settle are settled first.
	if err := s.settleAnnounced(ctx, s.logs.Pending()); err != nil {
		report.failures = append(report.failures, err)
	}
	complete, err := s.backfill(ctx, report)
	if err != nil {
		return err
	}
	if complete {
		if err := s.markPruned(ctx, report); err != nil {
			return err
		}
	}
	if err := s.sweepRuns(ctx, removing, report); err != nil {
		return err
	}
	if err := s.deleteRefs(ctx, report); err != nil {
		return err
	}
	if err := s.sweepCaches(ctx, removing, report); err != nil {
		return err
	}
	if err := s.sweepBlobs(ctx, removing, report); err != nil {
		return err
	}
	// After the retention, which made the objects of pruned runs unreachable (B117).
	return s.collectStep(ctx, report, daily)
}

// backfill records the ends of the runs that ended before run_files existed, in bounded
// statements, and says whether the record is complete: the retention starts only then, or a run
// without its row would never be pruned and the oldest retained age would be wrong (B75). Once
// complete, a pass pays one check for it.
func (s *HousekeepingService) backfill(ctx context.Context, report *passReport) (bool, error) {
	missing, err := s.record.MissingRunFiles(ctx)
	if err != nil || !missing {
		return !missing, err
	}
	var after uuid.UUID
	for {
		last, inserted, err := s.record.BackfillRunFiles(ctx, after, backfillBatch)
		if err != nil {
			return false, err
		}
		report.backfilled += inserted
		if last == uuid.Nil {
			return true, nil
		}
		after = last
	}
}

// markPruned marks the runs that ended longer ago than the retention, in batches, before
// anything of theirs is removed (B75), and ends the followers of their logs: a marked run never
// serves its log again, and the sweep after it, this pass's or the next one's, removes the files.
// A crash between the two leaves files that the next sweep removes, never a run that lacks its
// files without saying so.
func (s *HousekeepingService) markPruned(ctx context.Context, report *passReport) error {
	for report.marked < maximumPrunedRuns {
		var announced []uuid.UUID
		announce := func(runs []uuid.UUID) {
			announced = runs
			for _, run := range runs {
				s.logs.Prune(run)
			}
		}
		marked, err := s.record.MarkPruned(ctx, s.retention, min(pruneBatch, maximumPrunedRuns-report.marked), announce)
		if err != nil {
			// The commit's answer may be lost although it committed: only the record says.
			return errors.Join(err, s.settleAnnounced(ctx, announced))
		}
		for _, run := range announced {
			s.logs.Settle(run)
		}
		if len(marked) == 0 {
			return nil
		}
		report.marked += len(marked)
	}
	return nil
}

// settleAttempts bounds the reads of the record that settle announced prunes in one pass; what
// stays open, the next pass settles. defaultSettleLockTimeout bounds one read's wait for a mark
// that is still committing.
const (
	settleAttempts           = 3
	defaultSettleLockTimeout = 5 * time.Second
)

// settleAnnounced decides announced prunes whose mark's outcome is not established, by a read of
// the record that waits for a mark still committing (SettledMarks, at most settleLockTimeout)
// (B75): a run marked keeps its log closed for good, one not marked is served again.
// While the record cannot be read, the logs stay closed to new followers and ends: never a
// verdict for a run that may be marked, never a final refusal for one that may not.
func (s *HousekeepingService) settleAnnounced(ctx context.Context, runs []uuid.UUID) error {
	if len(runs) == 0 {
		return nil
	}
	var marked map[uuid.UUID]bool
	attempt := 0
	_, err := retry(ctx, func() error {
		attempt++
		reading, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordAttemptTimeout)
		defer cancel()
		var err error
		marked, err = s.record.SettledMarks(reading, runs, s.settleLockTimeout)
		return err
	}, func(error) bool { return attempt >= settleAttempts })
	if err != nil {
		return fmt.Errorf("settle %d announced prunes: %w", len(runs), err)
	}
	for _, run := range runs {
		if marked[run] {
			s.logs.Settle(run)
		} else {
			s.logs.Unprune(run)
		}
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
func (s *HousekeepingService) sweepRuns(ctx context.Context, removing remover, report *passReport) error {
	runs, _, err := removing.openDirectory(removing.data, runsDirectory, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = runs.Close() }() // a directory handle
	ids, err := directoryIDs(ctx, runs)
	if err != nil {
		return err
	}
	sweep := &runSweep{removing: removing, runs: runs, inUse: s.runsInUse(ctx, report), report: report}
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
	removing remover
	runs     *os.Root
	records  map[uuid.UUID]model.RunFiles
	inUse    map[uuid.UUID]bool
	report   *passReport
}

// sweepRun decides and removes the directory of one run.
func (s *HousekeepingService) sweepRun(ctx context.Context, sweep *runSweep, id uuid.UUID) {
	name, report, removing := id.String(), sweep.report, sweep.removing
	path := runsDirectory + "/" + name
	directory, inspected, err := removing.openDirectory(sweep.runs, name, true)
	switch {
	case errors.Is(err, errNotADirectory):
		report.discard(ctx, removing, path, inspected, model.RemovedOrphan)
		return
	case err != nil:
		report.failures = append(report.failures, err)
		return
	}
	found := model.RunDirectory{InUse: sweep.inUse == nil || sweep.inUse[id]}
	if record, known := sweep.records[id]; known {
		found.Record = &record
	}
	workspace, err := directory.Lstat(workspaceDirectory)
	if err == nil && workspace.IsDir() {
		found.HasWorkspace = true
	}
	action, kind := found.Decide()
	switch action {
	case model.RemoveDirectory:
		// A mark that committed in an earlier pass: its followers end before its log goes.
		s.logs.Prune(id)
		s.logs.Settle(id)
		logs := s.logNames(sweep, directory, id)
		report.discard(ctx, removing, path, inspected, kind)
		s.tellRemoved(sweep, id, logs)
	case model.RemoveWorkspaceOnly:
		report.discard(ctx, removing, path+"/"+workspaceDirectory, workspace, kind)
	case model.KeepDirectory:
	}
	if err := directory.Close(); err != nil {
		report.failures = append(report.failures, err)
	}
}

// logNames are the logs in a run's directory that the standbys are to be told of, none on a
// server without them.
func (s *HousekeepingService) logNames(sweep *runSweep, directory *os.Root, id uuid.UUID) []string {
	if s.copies == nil {
		return nil
	}
	entries, err := fs.ReadDir(directory.FS(), ".")
	if err != nil {
		sweep.report.failures = append(sweep.report.failures, fmt.Errorf("read the logs of run %s: %w", id, err))
	}
	var names []string
	for _, entry := range entries {
		name := path.Join(runsDirectory, id.String(), entry.Name())
		if _, _, isLog := runlog.ParseName(name); isLog {
			names = append(names, name)
		}
	}
	return names
}

// tellRemoved tells the standbys of a run's logs once its directory left its place.
func (s *HousekeepingService) tellRemoved(sweep *runSweep, id uuid.UUID, logs []string) {
	if _, err := sweep.runs.Lstat(id.String()); !errors.Is(err, fs.ErrNotExist) {
		return // still there: the next pass tries again
	}
	for _, name := range logs {
		s.copies.FileRemoved(name)
	}
}

// runsInUse answers the runs this server executes and those of which a container of this
// installation exists (whatever its state: the executor's own removal may still be at it), or
// nil while the runtime cannot be asked.
func (s *HousekeepingService) runsInUse(ctx context.Context, report *passReport) map[uuid.UUID]bool {
	inUse := map[uuid.UUID]bool{}
	if s.sandboxes != nil { // with the agents the server has no runtime and no sandbox of its own (W8g)
		leftovers, err := s.sandboxes.Leftovers(ctx)
		if err != nil {
			report.failures = append(report.failures, fmt.Errorf("ask the runtime for the containers of runs: %w", err))
			return nil
		}
		for _, leftover := range leftovers {
			inUse[leftover.Run] = true
		}
	}
	for _, run := range s.executions.Executing() {
		inUse[run] = true
	}
	return inUse
}

// deleteRefs deletes, in every project's repository, the run refs that model.RefAction lets go
// and the retired base refs older than RetiredBaseLife (B75). No object is pruned (W17b).
func (s *HousekeepingService) deleteRefs(ctx context.Context, report *passReport) error {
	projects, err := s.remote.Projects()
	if err != nil {
		return err
	}
	for _, project := range projects {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.deleteProjectRefs(ctx, project, report); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			report.failures = append(report.failures, fmt.Errorf("refs of project %s: %w", project, err))
		}
	}
	return nil
}

// deleteProjectRefs deletes the run refs of the project's repository that model.RefAction lets
// go, and the retired base refs no push can lean on any more.
func (s *HousekeepingService) deleteProjectRefs(ctx context.Context, project uuid.UUID, report *passReport) error {
	// Listed first: it completes a half-made repository, and one that stays held is waited for
	// only here (B75).
	runs, err := s.remote.RunRefs(ctx, project)
	switch {
	case errors.Is(err, git.ErrRefsBusy):
		report.refLocksBusy = append(report.refLocksBusy, project.String())
		return nil
	case err != nil:
		return err
	}
	// The ref locks a killed git left would fail every deletion below (B75): removed while
	// the pass holds the repository's refs lock exclusive, so no git of the server holds it.
	removed, err := s.remote.RemoveStaleRefLocks(ctx, project, refsLockWait)
	switch {
	case errors.Is(err, git.ErrRefsBusy):
		// A live writer (a push holds the lock for its whole upload), no fault: named, and the
		// deletions below recover on their own should they meet a stale lock.
		report.refLocksBusy = append(report.refLocksBusy, project.String())
	case err != nil:
		report.failures = append(report.failures, fmt.Errorf("the stale ref locks of project %s: %w", project, err))
	}
	if removed.Files > 0 {
		report.staleLocks = append(report.staleLocks, staleLock{project: project, removed: removed})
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
	return err
}

// Consolidate merges the packs of the project's repository (B75), a unit of work of the
// housekeeping queue; a repository another consolidation holds is left to it.
func (s *HousekeepingService) Consolidate(ctx context.Context, project uuid.UUID) error {
	we := wideevent.FromContext(ctx)
	we.UUID("project.id", project)
	if err := s.reconciled(ctx); err != nil {
		return fmt.Errorf("housekeeping waited for the reconciliation: %w", err)
	}
	consolidating, cancel := context.WithTimeout(ctx, consolidationTimeout)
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

// sweepCaches removes the cache directories of projects the record does not hold, and of the
// projects it holds the image caches no run used for imagecache.Life (sweepImageCaches).
func (s *HousekeepingService) sweepCaches(ctx context.Context, removing remover, report *passReport) error {
	caches, _, err := removing.openDirectory(removing.data, cachesDirectory, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = caches.Close() }() // a directory handle
	ids, err := directoryIDs(ctx, caches)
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
				s.removeProjectCaches(ctx, removing, caches, id, report)
			} else if s.serverExecutes {
				// A living project's caches are the server's own executor's; with agents they are
				// the agents' (B90): their executor mounts them, the server sees none of its sandboxes.
				s.sweepLivingCaches(ctx, removing, caches, id, report)
			}
		}
	}
	return nil
}

// sweepLivingCaches sweeps a living project's image caches, a failure kept for the pass.
func (s *HousekeepingService) sweepLivingCaches(ctx context.Context, removing remover, caches *os.Root, project uuid.UUID, report *passReport) {
	if err := s.sweepImageCaches(ctx, removing, caches, project, report); err != nil {
		report.failures = append(report.failures, fmt.Errorf("the image caches of project %s: %w", project, err))
	}
}

// removeProjectCaches removes the caches of a project the record does not hold.
func (s *HousekeepingService) removeProjectCaches(ctx context.Context, removing remover, caches *os.Root, project uuid.UUID, report *passReport) {
	inspected, err := caches.Lstat(project.String())
	if err != nil {
		report.failures = append(report.failures, err)
		return
	}
	report.discard(ctx, removing, cachesDirectory+"/"+project.String(), inspected, model.RemovedCache)
}

// sweepImageCaches removes the caches of images the project left: each image's caches
// (cache/<project>/images/<name>, a name the server writes, 64 hex digits) whose last use (their
// modification time, set at every mount) lies more than imagecache.Life back, but the newest one;
// and the caches of what the tools made that a server before B70's split kept for every image
// (cache/<project>/<name>), which nothing mounts any more. Each removal is on the pass's event.
func (s *HousekeepingService) sweepImageCaches(ctx context.Context, removing remover, caches *os.Root, project uuid.UUID, report *passReport) error {
	projectCaches, _, err := removing.openDirectory(caches, project.String(), false)
	if err != nil {
		return ignoreMissing(err)
	}
	defer func() { _ = projectCaches.Close() }() // a directory handle
	for _, cache := range model.SandboxCaches {
		if !cache.PerImage {
			continue
		}
		if information, err := projectCaches.Lstat(cache.Name); err == nil {
			report.discardCache(ctx, removing, projectCache{project: project, name: cache.Name, information: information, unused: s.now().Sub(information.ModTime())})
		}
	}
	images, _, err := removing.openDirectory(projectCaches, model.ImageCachesDirName, false)
	if err != nil {
		return ignoreMissing(err)
	}
	defer func() { _ = images.Close() }() // a directory handle
	now := s.now()
	expired, err := imagecache.Expired(ctx, images, now)
	if err != nil {
		return err
	}
	for name, information := range expired {
		// Claimed under the lock the executor takes for a run's use, after a second look: a run
		// that started since the decision, or that uses it still, keeps it.
		removed, claimed := s.executions.cacheUse.Claim(imagecache.Key(project, name), func() bool {
			return imagecache.StillUnused(images, name, information, now)
		})
		if !claimed {
			continue
		}
		s.discardClaimed(ctx, removing, report, removed, projectCache{
			project: project, name: model.ImageCachesDirName + "/" + name, information: information, unused: s.now().Sub(information.ModTime()),
		})
	}
	// What is left is bounded: the oldest entries go while the project holds more than its bound.
	return s.boundImageCaches(ctx, images, project, report)
}

// projectCache is a cache directory of a project, by its name below cache/<project>/, as
// inspected, unused for that long.
type projectCache struct {
	project     uuid.UUID
	name        string
	information fs.FileInfo
	unused      time.Duration
}

// discardClaimed removes a claimed image cache and ends its claim once the directory is in the
// trash (a run waiting for it makes a fresh one while the trash is emptied), on every way out, a
// panic too.
func (s *HousekeepingService) discardClaimed(ctx context.Context, removing remover, report *passReport, removed func(), cache projectCache) {
	var release sync.Once
	end := func() { release.Do(removed) }
	defer end()
	report.discardCacheThen(ctx, removing, cache, end)
}

// discardCache removes the project's cache directory and notes it for the pass's event: the
// project, the directory and how long it was unused.
func (r *passReport) discardCache(ctx context.Context, removing remover, cache projectCache) {
	r.discardCacheThen(ctx, removing, cache, func() {})
}

// discardCacheThen is discardCache, calling moved once the directory is in the trash.
func (r *passReport) discardCacheThen(ctx context.Context, removing remover, cache projectCache, moved func()) {
	path := cachesDirectory + "/" + cache.project.String() + "/" + cache.name
	removed, err := removing.discardThen(ctx, path, cache.information, moved)
	r.count(model.RemovedCache, removed, err, path)
	r.cacheRemovals = append(r.cacheRemovals, map[string]any{
		"project": cache.project.String(), "cache": cache.name, "unused_seconds": int64(cache.unused.Seconds()),
	})
}

// measure records the sizes of git/, runs/, cache/ and blobs/ and the age of the oldest run whose files
// are kept, within what is left of the pass's time.
func (s *HousekeepingService) measure(ctx context.Context, report *passReport) error {
	data, err := os.OpenRoot(s.data)
	if err != nil {
		return fmt.Errorf("open the data directory: %w", err)
	}
	defer func() { _ = data.Close() }() // a directory handle
	var failures []error
	for kind, name := range map[model.DataKind]string{model.DataGit: repositoryDirectory, model.DataRuns: runsDirectory, model.DataCache: cachesDirectory, model.DataBlobs: blobs.DirectoryName} {
		measured, err := s.remover.size(ctx, data, name)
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
// server writes them, in id order; anything else is never touched. It reads the directory a
// bounded batch at a time and stops when ctx ends.
func directoryIDs(ctx context.Context, directory *os.Root) ([]uuid.UUID, error) {
	names, err := directoryNames(ctx, directory, func(name string) bool {
		id, err := uuid.Parse(name)
		return err == nil && id.String() == name
	})
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, 0, len(names))
	for _, name := range names {
		ids = append(ids, uuid.MustParse(name))
	}
	slices.SortFunc(ids, func(left, right uuid.UUID) int { return slices.Compare(left[:], right[:]) })
	return ids, nil
}

// directoryNames answers the names of directory's entries that keep accepts; anything else is
// never touched. It reads the directory a bounded batch at a time and stops when ctx ends.
func directoryNames(ctx context.Context, directory *os.Root, keep func(name string) bool) ([]string, error) {
	listing, err := directory.Open(".")
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
	}
	defer func() { _ = listing.Close() }() // a directory handle
	var kept []string
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		names, err := listing.Readdirnames(readBatch)
		for _, name := range names {
			if keep(name) {
				kept = append(kept, name)
			}
		}
		if errors.Is(err, io.EOF) || len(names) == 0 {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", directory.Name(), err)
		}
	}
	return kept, nil
}

// passReport is what one pass did, for its wide event and its metrics.
type passReport struct {
	counts      map[model.RemovedKind]int
	bytes       map[model.RemovedKind]int64
	sizes       map[model.DataKind]int64
	marked      int
	backfilled  int
	quarantined int
	oldestAge   time.Duration
	oldestFound bool
	oldestKnown bool
	failures    []error
	// collections are the repositories' windows (B117); collectionJobs the windows of their own
	// the pass requested.
	collections    []collectionReport
	collectionJobs int
	// cacheRemovals are the project caches the pass removed (B70): project, cache, unused seconds;
	// cacheEvictions what it evicted from projects over their bound (boundImageCaches).
	cacheRemovals  []map[string]any
	cacheEvictions []imagecache.Eviction
	// staleLocks are the stale ref locks the pass removed, per repository; refLocksBusy the
	// repositories whose refs lock a live writer held past the pass's wait (B75).
	staleLocks   []staleLock
	refLocksBusy []string
}

// StaleLockRemote is what the start's removal of stale ref locks needs of the repositories.
type StaleLockRemote interface {
	Projects() ([]uuid.UUID, error)
	RemoveStaleRefLocks(ctx context.Context, project uuid.UUID, within time.Duration) (git.StaleRefLocks, error)
}

// RemoveStaleRefLocks removes the stale ref locks (packed-refs.lock, refs/**/*.lock) of every
// project's repository at the leader's start, before it admits a push or a fetch, a unit of work
// with its own wide event (B75). Each removal holds the repository's refs lock exclusive, taken only if it is free at
// once: a git that outlived the previous server holds it shared, and its repository is skipped and
// named on the event (degraded), as is one whose lock cannot be removed. Only a data directory
// whose repositories cannot be listed fails the start.
func RemoveStaleRefLocks(ctx context.Context, remote StaleLockRemote, emitter wideevent.Emitter) error {
	we := wideevent.Begin(emitter, "startup.ref_locks")
	defer we.Emit()
	projects, err := remote.Projects()
	if err != nil {
		we.Failure(err)
		return err
	}
	var removed []staleLock
	var skipped []string
	var failures []error
	for _, project := range projects {
		gone, err := remote.RemoveStaleRefLocks(ctx, project, 0)
		switch {
		case errors.Is(err, git.ErrRefsBusy):
			skipped = append(skipped, project.String())
		case err != nil:
			failures = append(failures, err) // what it removed before the failure is reported too
		}
		if gone.Files > 0 {
			removed = append(removed, staleLock{project: project, removed: gone})
		}
	}
	we.Int("git.repositories", len(projects)).Set("git.stale_ref_locks", staleLockFields(removed)).Set("git.ref_locks_busy", skipped)
	if err := errors.Join(failures...); err != nil {
		we.Err("git.ref_lock_error", err)
	}
	if len(skipped) > 0 || len(failures) > 0 {
		we.Bool("degraded", true)
	}
	we.Success()
	return nil
}

// staleLock are the stale ref locks removed from a project's repository.
type staleLock struct {
	project uuid.UUID
	removed git.StaleRefLocks
}

// staleLockFields are the removed locks as a wide event's field: repository and age.
func staleLockFields(locks []staleLock) []map[string]any {
	fields := make([]map[string]any, 0, len(locks))
	for _, lock := range locks {
		fields = append(fields, map[string]any{"repository": lock.project.String(), "files": lock.removed.Files, "oldest_seconds": int64(lock.removed.Oldest.Seconds())})
	}
	return fields
}

func newPassReport() *passReport {
	return &passReport{counts: map[model.RemovedKind]int{}, bytes: map[model.RemovedKind]int64{}, sizes: map[model.DataKind]int64{}}
}

// remove removes the entry name of parent and counts it as kind; a failure is kept and the pass
// goes on.
func (r *passReport) discard(ctx context.Context, removing remover, path string, inspected fs.FileInfo, kind model.RemovedKind) {
	removed, err := removing.discard(ctx, path, inspected)
	r.count(kind, removed, err, path)
}

// discardBlobThen is discard of a blob, calling moved once it left its path for the trash.
func (r *passReport) discardBlobThen(ctx context.Context, removing remover, path string, inspected fs.FileInfo, moved func()) {
	removed, err := removing.discardThen(ctx, path, inspected, moved)
	r.count(model.RemovedBlob, removed, err, path)
}

// count records a removal of kind that freed removed bytes, or its failure; an entry that was
// not the one decided on is quarantined in the trash.
func (r *passReport) count(kind model.RemovedKind, removed int64, err error, name string) {
	r.bytes[kind] += removed
	if errors.Is(err, errReplaced) {
		r.quarantined++
	}
	if err != nil {
		r.failures = append(r.failures, fmt.Errorf("remove %s: %w", name, err))
		return
	}
	r.counts[kind]++
}

// record writes the pass onto its wide event.
func (r *passReport) record(we *wideevent.Event, result string, duration time.Duration) {
	we.String("housekeeping.result", result).Duration("housekeeping.duration", duration).
		Int("housekeeping.marked", r.marked).Int("housekeeping.backfilled", r.backfilled).
		Int("housekeeping.quarantined", r.quarantined)
	for _, kind := range model.RemovedKinds() {
		we.Int("housekeeping.removed."+string(kind), r.counts[kind]).Int64("housekeeping.removed_bytes."+string(kind), r.bytes[kind])
	}
	for _, kind := range model.DataKinds() {
		we.Int64("data_directory.bytes."+string(kind), r.sizes[kind])
	}
	if r.oldestFound {
		we.Duration("housekeeping.oldest_retained_age", r.oldestAge)
	}
	collections := make([]map[string]any, 0, len(r.collections))
	for _, collection := range r.collections {
		collections = append(collections, collection.fields())
	}
	we.Set("housekeeping.collections", collections).Int("housekeeping.collection_jobs", r.collectionJobs)
	we.Set("housekeeping.cache_removals", append([]map[string]any{}, r.cacheRemovals...)).
		Set("housekeeping.cache_evictions", imagecache.EvictionFields(r.cacheEvictions))
	we.Set("housekeeping.stale_ref_locks", staleLockFields(r.staleLocks)).Set("housekeeping.ref_locks_busy", r.refLocksBusy)
}

// housekeepingMetrics are the metrics of the passes (B75): closed label sets only (MET-004).
type housekeepingMetrics struct {
	removed     *prometheus.CounterVec
	removedSize *prometheus.CounterVec
	duration    *prometheus.HistogramVec
	lastSuccess prometheus.Gauge
	dataSize    *prometheus.GaugeVec
	quarantined prometheus.Gauge
	// namedBlobs and trimmedRuns are of the files' total (B144).
	namedBlobs     prometheus.Gauge
	blobsOverTotal prometheus.Gauge
	trimmedRuns    prometheus.Counter
	mutex          sync.Mutex
	// oldestAge is the database's age of the oldest retained run when it was read, read at
	// oldestRead by the monotonic clock: the gauge adds the time since (B75: the database's
	// clock decides, the server's only measures how long ago it answered).
	oldestAge   time.Duration
	oldestRead  time.Time
	oldestFound bool
}

// observeNamed records what the record names after a removal of files, and how far what runs hold
// that have not ended is above maximum, 0 for none (B144).
func (m *housekeepingMetrics) observeNamed(named, open, maximum int64) {
	m.namedBlobs.Set(float64(named))
	over := int64(0)
	if maximum > 0 {
		over = max(open-maximum, 0)
	}
	m.blobsOverTotal.Set(float64(over))
}

func newHousekeepingMetrics(registerer prometheus.Registerer, namespace string) (*housekeepingMetrics, error) {
	metrics := &housekeepingMetrics{
		removed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "removed_total",
			Help: "What housekeeping removed, by kind: log, workspace, ref, orphan, cache (a directory), cache_entry (an entry evicted over the bound), blob (a file between agents).",
		}, []string{"kind"}),
		removedSize: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "removed_bytes_total",
			Help: "Bytes housekeeping freed, by kind; a ref frees none until W17b prunes objects.",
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
		quarantined: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "quarantined_entries",
			Help: "Entries of the trash that were not the ones a removal decided on, kept for an operator (B75).",
		}),
		namedBlobs: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "run_files_bytes",
			Help: "Bytes of the files between agents the record names, a file once per project, at the last removal.",
		}),
		blobsOverTotal: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "run_files_over_total_bytes",
			Help: "Bytes by which the files between agents that runs hold which have not ended, their parts included, are over the total, at the last removal; 0 within it or without one.",
		}),
		trimmedRuns: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "housekeeping", Name: "run_files_removed_runs_total",
			Help: "Ended runs whose files between agents were removed: parts past their time, and the oldest over the total.",
		}),
		dataSize: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "data_directory", Name: "bytes",
			Help: "Bytes of the files of the data directory after the last housekeeping pass, by part: git, runs, cache, blobs.",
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
	for _, collector := range []prometheus.Collector{metrics.namedBlobs, metrics.blobsOverTotal, metrics.trimmedRuns, metrics.removed, metrics.removedSize, metrics.duration, metrics.lastSuccess, metrics.dataSize, metrics.quarantined, oldest} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("housekeeping service: register metrics: %w", err)
		}
	}
	return metrics, nil
}

// observe records a pass's result, what it removed and what it measured.
// observeRemovals counts what the report removed, by kind, in count and bytes.
func (m *housekeepingMetrics) observeRemovals(report *passReport) {
	for kind, count := range report.counts {
		m.removed.WithLabelValues(string(kind)).Add(float64(count))
	}
	for kind, removed := range report.bytes {
		m.removedSize.WithLabelValues(string(kind)).Add(float64(removed))
	}
}

func (m *housekeepingMetrics) observe(report *passReport, result string, duration time.Duration) {
	m.duration.WithLabelValues(result).Observe(duration.Seconds())
	if result == passCompleted || result == passLimited {
		m.lastSuccess.SetToCurrentTime()
	}
	m.quarantined.Set(float64(report.quarantined))
	m.observeRemovals(report)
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
