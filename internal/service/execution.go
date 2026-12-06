package service

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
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

// Sandboxes run jobs: the boundary an agent takes over in version 2 (design "Parts", B50);
// internal/client/docker is the one of M1.
type Sandboxes interface {
	// Image answers the image's id, pulling it when the runtime lacks it (Create's first step).
	Image(ctx context.Context, image string, log io.Writer) (string, error)
	Create(ctx context.Context, job model.Job, log io.Writer) (model.Sandbox, error)
	Run(ctx context.Context, sandbox model.Sandbox, log io.Writer) (model.Termination, error)
	Remove(ctx context.Context, run uuid.UUID) error
	// Leftovers answers the containers and networks of this server's runs, whatever their state.
	Leftovers(ctx context.Context) ([]model.Leftover, error)
	// RemoveLeftover removes exactly the containers and networks of a leftover; gone ones are
	// no error.
	RemoveLeftover(ctx context.Context, leftover model.Leftover) error
}

// Leadership is the server's leadership of its installation (design B81). A paused server writes
// nothing: writers Await the resume, while the sandboxes run on. FenceContext bounds a unit of
// database work by the leadership: a pause ends it. A commit whose outcome is unknown pauses the
// server where the pool sees it (database.Watcher), and the resume's drain settles it, so a writer
// reads it back only after the next Await.
type Leadership interface {
	Await(ctx context.Context) error
	FenceContext(ctx context.Context) (context.Context, context.CancelFunc)
}

// errRunCancelled is the cause of an execution's end when its run was cancelled.
var errRunCancelled = errors.New("the run was cancelled")

// errRunEndedElsewhere is the cause of an execution's end when another hand finished its run (B66:
// a run that ended before its start, or B81's stated limit of a forbidden copy of the
// installation): the record holds the run's end and verdict, so this execution writes neither its
// stages nor a verdict, and counts no verdict.
var errRunEndedElsewhere = errors.New("the run was finished elsewhere")

// runEndedError is the cause Cancel gives: the run ended in the record in state. It is
// errRunCancelled for errors.Is when the run was cancelled, errRunEndedElsewhere when it was
// finished.
type runEndedError struct{ state model.RunState }

func (e runEndedError) Error() string { return fmt.Sprintf("%s: it is %s", e.sentinel(), e.state) }
func (e runEndedError) Is(target error) bool {
	return target == e.sentinel()
}

func (e runEndedError) sentinel() error {
	if e.state == model.RunStateFinished {
		return errRunEndedElsewhere
	}
	return errRunCancelled
}

// ExecutionService executes one queued run end to end: it moves it to running, checks out its
// workspace, creates and runs its sandbox with the log written, records the verdict, and
// removes the sandbox and the workspace (B20, B61 to B63, B69 to B71). The log stays.
type ExecutionService struct {
	runs      *RunService
	remote    Remote
	sandboxes Sandboxes
	logs      *runlog.Logs
	caches    string
	policy    string
	leader    Leadership
	// attemptTimeout bounds one write of a start or a verdict, and one read.
	attemptTimeout time.Duration
	// readEnd reads a run whose end met a verdict or a start before the change feed told it
	// (finishedElsewhere): the record's, a test's that fails.
	readEnd func(ctx context.Context, id uuid.UUID) (*model.Run, error)
	emitter wideevent.Emitter
	metrics executionMetrics
	mutex   sync.Mutex
	cancels map[uuid.UUID]context.CancelCauseFunc
	// pendingStages are the cancelled runs whose stages wait in their outcome file for the
	// record (settleCancelled), guarded by mutex.
	pendingStages map[uuid.UUID]struct{}
	// unreadable are the runs whose read to execute failed for good, each with its failure
	// (readiness), until the run is read, offered again or ends (forgetUnreadable).
	unreadable map[uuid.UUID]error
	// syncOutcome makes a saved outcome durable (the package's syncOutcome; tests count it).
	syncOutcome func(directory string) error
	// cacheUse is which image caches the sandboxes use, which housekeeping leaves alone (B70).
	cacheUse *imageCacheUse
}

// ExecutionServiceOptions are the dependencies of an ExecutionService; all are required but
// Leadership, nil for a server that always leads.
// DataDirectory holds the caches at cache/<project id>/<name>; ExecutionPolicy is the fingerprint
// of what the runs execute under (model.ExecutionPolicy), recorded on each (B74).
type ExecutionServiceOptions struct {
	RunService      *RunService
	Remote          Remote
	Sandboxes       Sandboxes
	Logs            *runlog.Logs
	DataDirectory   string
	ExecutionPolicy string
	Leadership      Leadership
	// RecordAttemptTimeout bounds one write of a start or a verdict; zero is 10 s.
	RecordAttemptTimeout time.Duration
	Emitter              wideevent.Emitter
	Registerer           prometheus.Registerer
	Namespace            string
}

// executionMetrics are the runs' metrics (B41): the runs by project, kind and verdict, how long
// their executions and their stages took, their logs' sizes and the sandboxes' failures by class.
type executionMetrics struct {
	finished     *prometheus.CounterVec
	duration     *prometheus.HistogramVec
	stages       *prometheus.HistogramVec
	logBytes     prometheus.Histogram
	failures     *prometheus.CounterVec
	readFailures prometheus.Counter
}

// durationBuckets are the bounds of the duration histograms, in seconds: a stage of milliseconds
// up to a recipe of an hour.
var durationBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 120, 300, 600, 1200, 3600}

// Every label is a closed set (MET-004): a project's figures come from the fact records and the
// live figures, never from a label (B41).
func newExecutionMetrics(namespace string) executionMetrics {
	return executionMetrics{
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "runs", Name: "finished_total",
			Help: "Runs the server executed to their end, by kind and verdict (green, red, errored, cancelled, stopped, ended_elsewhere: another hand finished the run, B66).",
		}, []string{"kind", "verdict"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "runs", Name: "execution_duration_seconds",
			Help:    "Time from a run's slot to its verdict, checkout and sandbox included, by verdict.",
			Buckets: durationBuckets,
		}, []string{"verdict"}),
		stages: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "runs", Name: "stage_duration_seconds",
			Help:    "Time a finished run spent in each stage (design B8), and from its request to its verdict (stage verdict).",
			Buckets: durationBuckets,
		}, []string{"stage"}),
		logBytes: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "runs", Name: "log_bytes",
			Help:    "The size of a finished run's log, at most 16 MiB (design B71).",
			Buckets: prometheus.ExponentialBuckets(1024, 4, 8), // 1 KiB to 16 MiB
		}),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "sandbox", Name: "failures_total",
			Help: "Runs that ended errored before or while their command ran (design B63), at their intake or their execution, by class: the infrastructure's (image_missing, not_started, out_of_memory, lost, infrastructure) and the tree's (commit_not_found, submodules, workspace_too_large).",
		}, []string{"class"}),
		readFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "runs", Name: "execution_read_failures_total",
			Help: "Reads of a run to execute that failed for good; the run stays queued for the next resynchronisation.",
		}),
	}
}

// NewExecutionService fails without a dependency or when its metrics are registered already.
func NewExecutionService(options *ExecutionServiceOptions) (*ExecutionService, error) {
	if options == nil || options.RunService == nil || options.Remote == nil || options.Sandboxes == nil || options.Logs == nil ||
		!filepath.IsAbs(options.DataDirectory) || options.ExecutionPolicy == "" || options.Emitter == nil || options.Registerer == nil {
		return nil, errors.New("execution service: RunService, Remote, Sandboxes, Logs, an absolute DataDirectory, ExecutionPolicy, Emitter and Registerer are required")
	}
	metrics := newExecutionMetrics(options.Namespace)
	for _, collector := range []prometheus.Collector{metrics.finished, metrics.duration, metrics.stages, metrics.logBytes, metrics.failures, metrics.readFailures} {
		if err := options.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("execution service: register metrics: %w", err)
		}
	}
	return &ExecutionService{
		runs: options.RunService, remote: options.Remote, sandboxes: options.Sandboxes, logs: options.Logs,
		caches: filepath.Join(options.DataDirectory, "cache"), policy: options.ExecutionPolicy, leader: options.Leadership, attemptTimeout: cmp.Or(options.RecordAttemptTimeout, recordAttemptTimeout), emitter: options.Emitter, metrics: metrics,
		cancels: map[uuid.UUID]context.CancelCauseFunc{}, pendingStages: map[uuid.UUID]struct{}{}, unreadable: map[uuid.UUID]error{}, syncOutcome: syncOutcome,
		readEnd: options.RunService.ByID, cacheUse: newImageCacheUse(),
	}, nil
}

// Cancel ends the execution of a run that ended in the record, in state (cancelled or
// finished), and drops a failed read of it; a run that does not execute here is left alone. It
// holds the mutex while it does both, so a read that failed for good meanwhile sees the end and is
// not reported (read).
func (s *ExecutionService) Cancel(run uuid.UUID, state model.RunState) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.unreadable, run)
	if cancel, found := s.cancels[run]; found {
		cancel(runEndedError{state: state})
	}
}

// Execute executes a queued run, a unit of work with its own wide event (LOG-001). The run stays
// queued while its workspace is checked out and its sandbox created, and becomes running with
// the sandbox's image digest (B61). A run that is no longer queued is left alone; a run cancelled
// meanwhile stops and leaves nothing behind (B62). When ctx ends, the server is stopping: the
// sandbox is removed and the run stays as it is for the reconciliation at the next start (B66).
func (s *ExecutionService) Execute(ctx context.Context, id uuid.UUID) {
	we := wideevent.Begin(s.emitter, "run.execute")
	defer we.Emit()
	we.UUID("run.id", id)
	ctx = wideevent.NewContext(ctx, we)
	started := time.Now()
	runContext, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	s.track(id, cancel)
	defer s.untrack(id)
	run, read := s.read(runContext, id)
	if !read {
		return
	}
	if run.State != model.RunStateQueued {
		we.String("run.skipped", "no longer queued").String("run.state", string(run.State)).Success()
		return
	}
	we.String("project.name", run.Project).String("run.recipe", run.Recipe.Name).String("run.commit", run.Commit)
	// The Scheduler gave the run its slot when it called Execute (B71).
	stages := &model.Stages{SlotGranted: &started}
	verdict := s.execute(runContext, ctx, run, stages)
	we.String("run.verdict", verdict)
	s.metrics.finished.WithLabelValues(string(run.Recipe.Kind), verdict).Inc()
	s.metrics.duration.WithLabelValues(verdict).Observe(time.Since(started).Seconds())
	if !we.HasError() {
		we.Success()
	}
}

// read reads the run to execute. The run holds its slot while a transient failure is tried again
// with backoff, under the run's own context: a cancel meanwhile ends it and frees the slot (B62).
// A permanent failure is reported (the event, a metric, readiness) and not tried again: the slot
// is freed, the run stays queued until the dispatcher's next resynchronisation offers it.
func (s *ExecutionService) read(ctx context.Context, id uuid.UUID) (*model.Run, bool) {
	we := wideevent.FromContext(ctx)
	var run *model.Run
	attempts, err := retry(ctx, func() error {
		read, cancel := context.WithTimeout(ctx, s.attemptTimeout)
		defer cancel()
		var err error
		run, err = s.runs.ByID(read, id)
		return err
	}, func(err error) bool { return finalError(err) || !transientFailure(err) })
	if attempts > 1 {
		we.Int("run.read_attempts", attempts)
	}
	var ended runEndedError
	switch {
	case err == nil:
		s.forgetUnreadable(id)
		return run, true
	case errors.As(context.Cause(ctx), &ended):
		// The end of the run may end the read itself: either way the run is no longer queued.
		we.String("run.skipped", "no longer queued").String("run.state", string(ended.state)).Success()
	case ctx.Err() != nil:
		we.String("run.stopped", "the server stopped while its read failed").Success()
	case !finalError(err):
		if ended, reported := s.reportUnreadable(ctx, id, err); !reported {
			// The run ended while its read failed: nothing waits for it.
			we.String("run.skipped", "no longer queued").String("run.state", string(ended.state)).Success()
			break
		}
		we.Failure(err).Bool("read.permanent", true)
		s.metrics.readFailures.Inc()
	default:
		we.Failure(err)
	}
	return nil, false
}

// reportUnreadable keeps a run's read that failed for good for readiness, unless the run ended
// meanwhile: the end is checked under the mutex Cancel holds, so a Cancel either came first and is
// seen here, or comes after and drops the report.
func (s *ExecutionService) reportUnreadable(ctx context.Context, id uuid.UUID, err error) (runEndedError, bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var ended runEndedError
	if errors.As(context.Cause(ctx), &ended) {
		return ended, false
	}
	s.unreadable[id] = err
	return runEndedError{}, true
}

// unreadableRuns answers the runs whose read to execute failed for good and is still reported.
func (s *ExecutionService) unreadableRuns() []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Collect(maps.Keys(s.unreadable))
}

// forgetUnreadable drops a run's failed read: the run was read, is offered again or ended.
func (s *ExecutionService) forgetUnreadable(run uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.unreadable, run)
}

// unreadableError reports the runs whose read to execute failed for good and that were neither
// read since, offered again nor ended (readiness); nil when there are none.
func (s *ExecutionService) unreadableError() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return unreadableReport(s.unreadable)
}

// Executing answers the runs this server executes now.
func (s *ExecutionService) Executing() []uuid.UUID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return slices.Collect(maps.Keys(s.cancels))
}

func (s *ExecutionService) track(run uuid.UUID, cancel context.CancelCauseFunc) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.cancels[run] = cancel
}

func (s *ExecutionService) untrack(run uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.cancels, run)
}

// The verdict label of an execution that ended without one: its run was cancelled, the server
// stopped, or another hand finished its run (B66).
const (
	verdictCancelled      = "cancelled"
	verdictStopped        = "stopped"
	verdictEndedElsewhere = "ended_elsewhere"
)

// execute runs the queued run and answers the label of how it ended. ctx is the run's own,
// ended by a cancel; server lives as long as the server does.
// stages are the boundaries the run passes here (B8): what Start and Finish record with it.
func (s *ExecutionService) execute(ctx, server context.Context, run *model.Run, stages *model.Stages) string {
	we := wideevent.FromContext(ctx)
	if kept, found := loadOutcome(s.logs.Directory(run.ID)); found && !kept.Cancelled {
		// An earlier attempt decided this run (its setup failed) and the record never got it:
		// that verdict stands with the stages it measured; a run never goes back to queued once
		// decided (B62, B66).
		we.Bool("run.recovered_verdict", true)
		earlier := kept.stages()
		return s.finish(ctx, server, run, nil, ending{outcome: kept.Outcome, stages: &earlier})
	}
	log, err := s.logs.Create(run.ID)
	if err != nil {
		wideevent.FromContext(ctx).Err("run.error", err)
		return s.finish(ctx, server, run, nil, ending{outcome: model.Errored("the log could not be written"), stages: stages})
	}
	// Closed on every way out, a panic too: an open writer would refuse the run's next attempt
	// (runlog.ErrWriting). Closing twice is harmless.
	defer func() { _ = log.Close() }()
	workspace := filepath.Join(s.logs.Directory(run.ID), "workspace")
	defer s.removeWorkspace(ctx, workspace)
	// The run uses its image's caches until its sandbox is removed below, where it releases them;
	// released again on every way out, a panic too (release is idempotent), so no use leaks.
	defer s.cacheUse.release(run.ID)
	termination, started, err := s.sandbox(ctx, server, run, sandboxOutputs{workspace: workspace, log: log, stages: stages})
	// The sandbox goes before anything is written: a container a failed stop left alive never
	// waits behind the database (B71).
	s.removeSandbox(server, run.ID)
	s.cacheUse.release(run.ID) // the sandbox that mounted its image's caches is gone
	stages.SandboxRemoved = now()
	switch {
	case errors.Is(context.Cause(ctx), errRunCancelled), errors.Is(context.Cause(ctx), errRunEndedElsewhere):
		return s.endedMeanwhile(ctx, server, run, log, stages)
	case ctx.Err() != nil:
		closeLog(ctx, log)
		we.String("run.stopped", "the server stopped")
		return verdictStopped
	case err != nil:
		we.Err("run.error", err)
		s.CountFailure(err)
		return s.finish(ctx, server, run, log, ending{outcome: failureOutcome(err), started: started, stages: stages})
	}
	outcome, decided := termination.Outcome(run.Recipe.Timeout)
	if !decided {
		return s.endedMeanwhile(ctx, server, run, log, stages)
	}
	we.String("sandbox.termination", string(termination.Kind))
	if outcome.Verdict == model.VerdictErrored {
		s.metrics.failures.WithLabelValues(string(termination.Kind)).Inc()
	}
	return s.finish(ctx, server, run, log, ending{outcome: outcome, started: true, stages: stages})
}

// endedMeanwhile ends the execution of a run that ended in the record while it executed: its log
// is closed; cancelled, the stages it passed go beside the cancel; finished by another hand,
// nothing of this execution is written (endedElsewhere).
func (s *ExecutionService) endedMeanwhile(ctx, server context.Context, run *model.Run, log *runlog.Writer, stages *model.Stages) string {
	if s.finishedElsewhere(ctx, server, run.ID) {
		closeLog(server, log)
		s.logs.End(run.ID)
		return s.endedElsewhere(ctx, run.ID)
	}
	return s.cancelled(server, run, log, stages)
}

// finishedElsewhere says whether the run's end in the record is a finish by another hand, not a
// cancel: the cause Cancel gave, else (a conflict the change feed has not announced yet) one
// bounded read of the run. A read that fails asks the cause again (the feed may have told it
// meanwhile); without one it takes the end for a cancel, whose guarded stage write changes nothing
// on a finished run, and says so on the execution's event (LOG-002).
func (s *ExecutionService) finishedElsewhere(ctx, server context.Context, id uuid.UUID) bool {
	if finished, known := endedAs(context.Cause(ctx)); known {
		return finished
	}
	read, cancel := context.WithTimeout(server, s.attemptTimeout)
	defer cancel()
	current, err := s.readEnd(read, id)
	if err == nil {
		return current.State == model.RunStateFinished
	}
	if finished, known := endedAs(context.Cause(ctx)); known {
		return finished
	}
	wideevent.FromContext(ctx).Err("run.end_read_error", err).String("run.end_fallback", "taken for a cancel").Bool("degraded", true)
	return false
}

// endedAs reads a cause Cancel gave: finished by another hand, or cancelled; known is false for
// none of them.
func endedAs(cause error) (finished, known bool) {
	switch {
	case errors.Is(cause, errRunEndedElsewhere):
		return true, true
	case errors.Is(cause, errRunCancelled):
		return false, true
	}
	return false, false
}

// endedElsewhere ends the execution of a run another hand finished: what it kept for the record
// goes, and the run ends with the label that says so, never as a cancel (B66).
func (s *ExecutionService) endedElsewhere(ctx context.Context, id uuid.UUID) string {
	removeOutcome(s.logs.Directory(id))
	wideevent.FromContext(ctx).String("run.ended", "finished elsewhere")
	return verdictEndedElsewhere
}

// cancelled ends the execution of a run cancelled meanwhile: its log is closed, and the stages it
// passed are written beside the cancel, which they never change (B8, B62).
func (s *ExecutionService) cancelled(server context.Context, run *model.Run, log *runlog.Writer, stages *model.Stages) string {
	closeLog(server, log)
	stages.LogBytes = new(log.Size())
	s.logs.End(run.ID)
	s.recordCancelledStages(server, run.ID, *stages)
	return verdictCancelled
}

// now is the server's clock as a stage's time (B8).
func now() *time.Time { return new(time.Now()) }

// reported is a time the runtime client reported, nil for one it did not.
func reported(moment time.Time) *time.Time {
	if moment.IsZero() {
		return nil
	}
	return &moment
}

// removeSandbox removes the run's container and network, retrying until it succeeds or the
// server stops: the run keeps its slot meanwhile, so a sandbox the runtime cannot remove never
// lets more sandboxes run than RUNS_AT_ONCE. What a stopping server could not remove, the next
// start removes (B66).
func (s *ExecutionService) removeSandbox(server context.Context, run uuid.UUID) {
	attempts, err := retry(server, func() error { return s.sandboxes.Remove(server, run) }, func(error) bool { return false })
	we := wideevent.FromContext(server)
	if attempts > 1 {
		we.Int("sandbox.remove_attempts", attempts)
	}
	if err != nil {
		we.Err("sandbox.remove_error", err).Bool("degraded", true)
	}
}

// checkout bounds the run's tree and checks out its workspace (B69, B92), and answers the commit
// it sits at and its tree. A partial checkout an earlier attempt left goes first. The checkout's
// stage runs from the bound to the checkout's end, a failed one's too, and holds the files and
// bytes of the tree as they were counted (B8).
func (s *ExecutionService) checkout(ctx context.Context, run *model.Run, workspace string, stages *model.Stages) (commit, tree string, err error) {
	if err := removeTree(workspace); err != nil {
		return "", "", err
	}
	stages.CheckoutBegan = now()
	defer func() { stages.CheckoutEnded = now() }()
	// The tree was counted at intake (B92): only a run without totals is walked here.
	totals, err := s.runs.Bound(ctx, run)
	if err != nil {
		return "", "", err
	}
	// One hold over P(T)'s write and the fetch that reads it (B117).
	held, release, err := s.remote.Hold(ctx, run.ProjectID, model.HoldCheckout)
	if err != nil {
		return "", "", err
	}
	defer release()
	if commit, err = s.workspaceCommit(held, run); err != nil {
		return "", "", err
	}
	if tree, err = s.remote.Checkout(held, run.ProjectID, commit, workspace); err != nil {
		return "", "", err
	}
	if totals != nil { // the workspace holds the tree's blobs as they were counted (B92)
		stages.CheckoutFiles, stages.CheckoutBytes = &totals.Files, &totals.Bytes
	}
	return commit, tree, nil
}

// sandboxOutputs are where an execution's sandbox puts what it makes: the workspace's directory,
// the log and the stages it measures (B8).
type sandboxOutputs struct {
	workspace string
	log       io.Writer
	stages    *model.Stages
}

// sandbox checks out the workspace, creates the sandbox, starts the run with its image digest
// and runs the sandbox. A sandbox an earlier server left for the run is removed first. started
// says whether the record holds the run as running. ctx is the execution's, which a cancel of the
// run ends; server ends only with the server, so a cancel does not stop the start's write.
func (s *ExecutionService) sandbox(ctx, server context.Context, run *model.Run, out sandboxOutputs) (termination model.Termination, started bool, err error) {
	workspace, log, stages := out.workspace, out.log, out.stages
	commit, tree, err := s.checkout(ctx, run, workspace, stages)
	if err != nil {
		return model.Termination{}, false, err
	}
	job := model.Job{Run: run.ID, Image: run.Image, Command: run.Recipe.Command, Timeout: run.Recipe.Timeout, Workspace: workspace}
	if err := s.sandboxes.Remove(ctx, run.ID); err != nil {
		return model.Termination{}, false, err
	}
	stages.SandboxPrepared = now()
	// The image first: the caches of what its tools made are its own (B70).
	job.ImageDigest, err = s.sandboxes.Image(ctx, run.Image, log)
	stages.ImageReady = now()
	if err != nil {
		return model.Termination{}, false, err
	}
	if job.Caches, err = s.ensureCaches(ctx, run, job.ImageDigest); err != nil {
		return model.Termination{}, false, err
	}
	sandbox, err := s.sandboxes.Create(ctx, job, log)
	// A failed creation still answers the steps it measured.
	stages.NetworkCreated, stages.ContainerCreated = reported(sandbox.NetworkCreated), reported(sandbox.ContainerCreated)
	if err != nil {
		return model.Termination{}, false, err
	}
	stages.SandboxCreated = now()
	wideevent.FromContext(ctx).String("sandbox.image_digest", sandbox.ImageDigest)
	// A cancel of the run does not stop the write (B62 decides between them); the server's stop does.
	if err := s.start(wideevent.NewContext(server, wideevent.FromContext(ctx)), run.ID, model.Start{
		ImageDigest: sandbox.ImageDigest, Tree: tree, WorkspaceCommit: commit, ExecutionPolicy: s.policy,
	}, *stages); err != nil {
		if errors.Is(err, model.ErrConflict) {
			return model.Termination{Kind: model.TerminationCancelled}, false, nil
		}
		return model.Termination{}, false, err
	}
	if ctx.Err() != nil {
		// The run was cancelled meanwhile, or the server stops: the launch ends here (B62).
		return model.Termination{Kind: model.TerminationCancelled}, true, nil //nolint:nilerr // a cancel is no failure of the launch
	}
	stages.CommandStarted = now()
	termination, err = s.sandboxes.Run(ctx, sandbox, log)
	stages.CommandEnded = now()
	return termination, true, err
}

// start moves the run to running (the assignment of M1, B62) with the stages up to its sandbox's
// creation (B8), as guarded says.
func (s *ExecutionService) start(ctx context.Context, id uuid.UUID, start model.Start, stages model.Stages) error {
	attempts, err := s.guarded(ctx, id, func(attempt context.Context) error {
		_, err := s.runs.Start(attempt, id, start, stages)
		return err
	}, func(current model.Run) bool { return startedAs(current, start) })
	if attempts > 1 {
		wideevent.FromContext(ctx).Int("run.start_attempts", attempts)
	}
	return err
}

// guarded writes one guarded move of the run (B62) until it succeeds, fails for good or ctx
// ends, and answers the attempts it took. Each attempt waits until the server leads, runs fenced
// by the leadership (a pause ends it) and bounded by attemptTimeout. An attempt whose commit's
// outcome is unknown (sent, then a timeout or a lost connection: it may still commit) has paused
// the server (B81) before it returns, and the drain of the resume ends the write's session, so
// when the next attempt finds the run moved on (model.ErrConflict), the record holds every earlier
// attempt's outcome and is read back: a run as isOwn says is this execution's own earlier write,
// since only the execution holding the run's slot in the one leading process moves it. Anything
// else (a cancel won) stays the conflict. Without a Leadership, nothing pauses and nothing is
// fenced.
func (s *ExecutionService) guarded(ctx context.Context, id uuid.UUID, move func(attempt context.Context) error, isOwn func(model.Run) bool) (int, error) {
	failed := false
	return retry(ctx, func() error {
		if err := awaitLeader(ctx, s.leader); err != nil {
			return err
		}
		fencedContext, release := fence(ctx, s.leader)
		defer release()
		attempt, cancel := context.WithTimeout(fencedContext, s.attemptTimeout)
		defer cancel()
		err := move(attempt)
		if failed && errors.Is(err, model.ErrConflict) {
			current, readError := s.runs.ByID(attempt, id)
			if readError != nil {
				return readError
			}
			if isOwn(*current) {
				return nil
			}
		}
		failed = failed || err != nil
		return err
	}, finalError)
}

// fence is the leadership's FenceContext, or ctx itself without one.
func fence(ctx context.Context, leader Leadership) (context.Context, context.CancelFunc) {
	if leader == nil {
		return ctx, func() {}
	}
	return leader.FenceContext(ctx)
}

// startedAs says whether run is running as start moved it.
func startedAs(run model.Run, start model.Start) bool {
	return run.State == model.RunStateRunning && run.ImageDigest == start.ImageDigest && run.Tree == start.Tree &&
		run.WorkspaceCommit == start.WorkspaceCommit && run.ExecutionPolicy == start.ExecutionPolicy
}

// awaitLeader waits until the server leads; without a Leadership it always does.
func awaitLeader(ctx context.Context, leader Leadership) error {
	if leader == nil {
		return nil
	}
	return leader.Await(ctx)
}

// workspaceCommit is the commit a run's workspace is checked out at: P(T) of a pushed snapshot,
// whatever parent it was pushed on, so equal trees give an equal workspace (B67, B74); the commit
// of a run with a ref.
func (s *ExecutionService) workspaceCommit(ctx context.Context, run *model.Run) (string, error) {
	return workspaceCommitOf(ctx, s.remote, *run)
}

func workspaceCommitOf(ctx context.Context, remote Remote, run model.Run) (string, error) {
	if run.Pushed {
		return remote.SnapshotCommit(ctx, run.ProjectID, run.Tree)
	}
	return run.Commit, nil
}

// ensureCaches creates the run's project's cache directories, owned by the server's user, which
// is the sandbox's (B70): a download cache at <cache>/<project>/<name>, a cache of what the
// image's tools made at <cache>/<project>/images/<sha256 of the digest>/<name>, so another image
// starts with a fresh one and the same image keeps its own. The run uses its image's caches from
// here until its sandbox is removed (imageCacheUse: housekeeping leaves them alone; one it is
// removing is waited for and made afresh), and their directory gets its modification time set at
// every use.
func (s *ExecutionService) ensureCaches(ctx context.Context, run *model.Run, digest string) ([]model.Cache, error) {
	project, name := run.ProjectID, imageCacheName(digest)
	if err := s.cacheUse.acquire(ctx, run.ID, project, imageCacheKey(project, name)); err != nil {
		return nil, fmt.Errorf("wait for the removal of the image's caches: %w", err)
	}
	namespace := filepath.Join(s.caches, project.String(), imageCachesDirectory, name)
	caches := make([]model.Cache, 0, len(model.SandboxCaches))
	for _, cache := range model.SandboxCaches {
		cache.Path = filepath.Join(s.caches, project.String(), cache.Name)
		if cache.PerImage {
			cache.Path = filepath.Join(namespace, cache.Name)
		}
		if err := os.MkdirAll(cache.Path, 0o750); err != nil {
			return nil, fmt.Errorf("create the cache %s: %w", cache.Name, err)
		}
		caches = append(caches, cache)
	}
	used := time.Now()
	if err := os.Chtimes(namespace, used, used); err != nil {
		return nil, fmt.Errorf("mark the use of the image's caches %s: %w (the server's user must own that directory: "+
			"give it back to that user, or remove it, which starts the image's caches afresh)", namespace, err)
	}
	return caches, nil
}

// imageCachesDirectory holds a project's caches per image (ensureCaches).
const imageCachesDirectory = "images"

// imageCacheName is the directory of an image's caches: the sha256 of its digest, a name the
// server writes for any runtime's form of the digest.
func imageCacheName(digest string) string {
	sum := sha256.Sum256([]byte(digest))
	return hex.EncodeToString(sum[:])
}

// CountFailure counts a run that ended errored before its command ran by its failure's class
// (sandbox_failures_total, B63): an execution's failure, or a tree the intake refused (B92).
func (s *ExecutionService) CountFailure(cause error) {
	s.metrics.failures.WithLabelValues(failureClass(cause)).Inc()
}

// failureClass is the class of a failure before a run's command ended, a closed set (MET-004)
// beside the termination kinds of a sandbox that ran (B63).
func failureClass(err error) string {
	switch {
	case errors.Is(err, model.ErrCommitNotFound):
		return "commit_not_found"
	case errors.Is(err, model.ErrSubmodules):
		return "submodules"
	case errors.Is(err, model.ErrWorkspaceTooLarge):
		return "workspace_too_large"
	case errors.Is(err, model.ErrImageMissing):
		return "image_missing"
	case errors.Is(err, model.ErrSandboxNotStarted):
		return string(model.TerminationNotStarted)
	default:
		return "infrastructure"
	}
}

// failureOutcome is the errored outcome of a run that failed before its command ended (B63,
// B69).
func failureOutcome(err error) model.Outcome {
	switch {
	case errors.Is(err, model.ErrCommitNotFound):
		return model.Errored(model.ErrCommitNotFound.Error())
	case errors.Is(err, model.ErrSubmodules):
		return model.Errored(model.ErrSubmodules.Error())
	case errors.Is(err, model.ErrWorkspaceTooLarge):
		return model.Errored(err.Error()) // model.TreeBounds.Check names the sentinel first, then the counts
	case errors.Is(err, model.ErrNotCounted):
		return model.Errored(err.Error()) // the intake names the sentinel first, then its timeout (B92)
	case errors.Is(err, model.ErrImageMissing):
		return model.Errored("the image is missing: " + err.Error())
	case errors.Is(err, model.ErrSandboxNotStarted):
		return model.Errored("the sandbox did not start: " + err.Error())
	default:
		return model.Errored("the infrastructure failed: " + err.Error())
	}
}

// ending is how an execution ended: its outcome, whether the record held the run as running, and
// the stages it passed (B8).
type ending struct {
	outcome model.Outcome
	started bool
	stages  *model.Stages
}

// finish closes the log, so its every byte is written before the verdict is, and records the
// outcome (B72). A run cancelled meanwhile keeps its cancel.
func (s *ExecutionService) finish(ctx, server context.Context, run *model.Run, log *runlog.Writer, end ending) string {
	outcome, stages := end.outcome, end.stages
	we := wideevent.FromContext(ctx)
	if log != nil {
		if outcome.Verdict == model.VerdictErrored {
			fmt.Fprintf(log, "\n[builder] errored: %s\n", outcome.Summary)
		}
		closeLog(ctx, log)
		stages.LogBytes = new(log.Size())
	}
	we.String("run.summary", outcome.Summary)
	// The verdict is kept beside the log before the record gets it: a server that stops before
	// the write succeeds finishes the run from it at its next start (B66). The outcome of a run
	// that has not started (its setup failed while queued) is synced at once: lost, the run would
	// execute again and might end green. A started run's is synced only once a write to the record
	// failed (keepOutcome): lost, the run ends errored, and its verdict waits for no disk flush.
	directory := s.logs.Directory(run.ID)
	saveError := saveOutcome(directory, keptOutcome{Outcome: outcome, Stages: stages})
	if saveError != nil {
		we.Err("run.outcome_error", saveError).Bool("degraded", true)
	}
	synced := saveError != nil // nothing saved, nothing to sync
	if !synced && !end.started {
		s.syncKept(ctx, directory)
		synced = true
	}
	// The verdict is kept beside the log, so a server that stops before the write succeeds
	// finishes the run from it at its next start; a paused one waits for its resume (B81).
	var finished *model.Run
	attempts, err := s.guarded(wideevent.NewContext(server, we), run.ID, func(attempt context.Context) error {
		var err error
		finished, err = s.runs.Finish(attempt, run.ID, outcome, *stages)
		if !synced && s.keepOutcome(attempt, directory, err) {
			synced = true
		}
		return err
	}, func(current model.Run) bool {
		if !finishedAs(current, outcome) {
			return false
		}
		finished = &current // its own earlier write, read back
		return true
	})
	if attempts > 1 {
		we.Int("run.finish_attempts", attempts)
	}
	if err != nil && !errors.Is(err, model.ErrConflict) {
		we.Failure(err)
		return string(outcome.Verdict)
	}
	// The run ended in the record (finished, or ended meanwhile): its log's followers end here
	// too, not only through the change feed, which may miss a change while it reconnects (B72).
	switch {
	case err != nil && s.finishedElsewhere(ctx, server, run.ID):
		s.logs.End(run.ID)
		return s.endedElsewhere(ctx, run.ID)
	case err != nil:
		// A cancel won while the verdict was written: the stages go beside the cancel (B8, B62),
		// kept in the outcome file until the record has them.
		s.recordCancelledStages(server, run.ID, *stages)
		s.logs.End(run.ID)
		return verdictCancelled
	}
	removeOutcome(s.logs.Directory(run.ID))
	s.logs.End(run.ID)
	s.ObserveStages(we, finished)
	return string(outcome.Verdict)
}

// finishedAs says whether run ended as outcome says.
func finishedAs(run model.Run, outcome model.Outcome) bool {
	return run.State == model.RunStateFinished && run.Verdict == outcome.Verdict && run.Summary == outcome.Summary
}

// ObserveStages puts the stage durations of a finished run on its execution's wide event and into
// the stage histogram and the log size into its own (B8, LOG-005, MET): the runs of M1 and of the
// agents alike.
func (s *ExecutionService) ObserveStages(we *wideevent.Event, run *model.Run) {
	for _, stage := range append(run.StageDurations(), run.AgentInnerStages()...) {
		we.Duration("run.stage."+string(stage.Stage), stage.Duration)
		s.metrics.stages.WithLabelValues(string(stage.Stage)).Observe(stage.Duration.Seconds())
	}
	if run.Stages.LogBytes != nil {
		s.metrics.logBytes.Observe(float64(*run.Stages.LogBytes))
	}
}

func closeLog(ctx context.Context, log *runlog.Writer) {
	if err := log.Close(); err != nil {
		wideevent.FromContext(ctx).Err("log.error", err).Bool("degraded", true)
	}
}

func (s *ExecutionService) removeWorkspace(ctx context.Context, workspace string) {
	if err := removeTree(workspace); err != nil {
		wideevent.FromContext(ctx).Err("workspace.remove_error", err).Bool("degraded", true)
	}
}

// recordAttemptTimeout bounds one write of a verdict to the record.
const recordAttemptTimeout = 10 * time.Second

// finalError says whether a write of the record failed for good: the run moved on, the write
// broke a rule or names nothing. Anything else (the database, the network) is tried again.
func finalError(err error) bool {
	return errors.Is(err, model.ErrConflict) || errors.Is(err, model.ErrInvalid) || errors.Is(err, model.ErrNotFound)
}

// outcomeFile holds a verdict between its decision and its write to the record.
const outcomeFile = "outcome.json"

// keptOutcome is what outcome.json holds: the outcome's fields as every server writes them
// (Verdict, ExitCode, Summary, the names of model.Outcome) and the stages the run passed (B8),
// which a file of an earlier server lacks: it reads as an outcome without stages.
//
// A cancelled run's file has no verdict: Cancelled says it holds only the stages its execution
// passed, waiting for the guarded write beside the cancel (recordCancelledStages).
type keptOutcome struct {
	model.Outcome
	Stages    *model.Stages `json:",omitempty"`
	Cancelled bool          `json:",omitempty"`
}

// stages are the kept stages, none for a file without them.
func (k keptOutcome) stages() model.Stages {
	if k.Stages == nil {
		return model.Stages{}
	}
	return *k.Stages
}

// saveOutcome writes the outcome into the run's directory, replacing it whole: the file is
// written beside it and renamed over it, so a reader finds the old state or the new one. It is not
// synced: a stopped server finds it in the page cache, and a crash of the machine before the
// record holds the verdict may lose it, which loadOutcome reads as no verdict kept (B66).
func saveOutcome(directory string, kept keptOutcome) error {
	encoded, err := json.Marshal(kept)
	if err != nil {
		return fmt.Errorf("encode the outcome: %w", err)
	}
	staged := filepath.Join(directory, outcomeFile+".new")
	if err := os.WriteFile(staged, encoded, 0o600); err != nil {
		return fmt.Errorf("write the outcome: %w", err)
	}
	if err := os.Rename(staged, filepath.Join(directory, outcomeFile)); err != nil {
		return fmt.Errorf("write the outcome: %w", err)
	}
	return nil
}

// keepOutcome syncs a saved outcome whose write to the record failed, and answers whether it
// did: the record may stay down for long, or refuse the write for good, and the file carries the
// verdict over a crash of the machine from now on (B66). A conflict is no failure: the record
// holds an end, and the file goes.
func (s *ExecutionService) keepOutcome(ctx context.Context, directory string, err error) bool {
	if err == nil || errors.Is(err, model.ErrConflict) {
		return false
	}
	s.syncKept(ctx, directory)
	return true
}

// syncKept syncs a saved outcome; a failure is recorded, the verdict still goes to the record.
func (s *ExecutionService) syncKept(ctx context.Context, directory string) {
	if err := s.syncOutcome(directory); err != nil {
		wideevent.FromContext(ctx).Err("run.outcome_error", err).Bool("degraded", true)
	}
}

// syncOutcome makes a saved outcome durable: the file, then the directory that holds its rename.
func syncOutcome(directory string) error {
	return errors.Join(syncPath(filepath.Join(directory, outcomeFile)), syncPath(directory))
}

func syncPath(path string) error {
	opened, err := os.Open(path) //nolint:gosec // G304: the run's own directory
	if err != nil {
		return fmt.Errorf("sync %s: %w", path, err)
	}
	if err := errors.Join(opened.Sync(), opened.Close()); err != nil {
		return fmt.Errorf("sync %s: %w", path, err)
	}
	return nil
}

// loadOutcome reads an outcome a stopped server left, with its stages when the file has them;
// found is false without one.
func loadOutcome(directory string) (keptOutcome, bool) {
	encoded, err := os.ReadFile(filepath.Join(directory, outcomeFile)) //nolint:gosec // G304: the run's own directory
	if err != nil {
		return keptOutcome{}, false
	}
	var kept keptOutcome
	if json.Unmarshal(encoded, &kept) != nil || (kept.Verdict == "" && !kept.Cancelled) {
		return keptOutcome{}, false
	}
	return kept, true
}

// removeOutcome removes the outcome once the record holds the end, and a staged copy a crash in
// the middle of saveOutcome left.
func removeOutcome(directory string) {
	for _, name := range []string{outcomeFile, outcomeFile + ".new"} {
		_ = os.Remove(filepath.Join(directory, name)) // a leftover file is read only for a running or queued run
	}
}

// removeTree removes a workspace the sandbox wrote, read-only directories included (Go's module
// cache makes its files and directories read-only): it gives the owner write permission on every
// directory first, inside the tree only (os.Root: a symlink the sandbox left cannot lead out),
// then removes the tree. A missing tree is no error; a link in place of the tree is removed
// itself, never followed (B75: what a sandbox wrote may point anywhere).
func removeTree(path string) error {
	information, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect %s: %w", path, err)
	}
	if !information.IsDir() {
		return os.Remove(path)
	}
	root, err := os.OpenRoot(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}
	walkError := fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			return nil //nolint:nilerr // what cannot be walked, RemoveAll reports
		}
		information, err := entry.Info()
		if err != nil {
			return nil //nolint:nilerr // the same
		}
		return root.Chmod(name, information.Mode().Perm()|0o700)
	})
	if err := errors.Join(walkError, root.Close()); err != nil {
		return fmt.Errorf("make %s writable: %w", path, err)
	}
	return os.RemoveAll(path)
}
