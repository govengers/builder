package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// runsTable is the table whose changes the Dispatcher follows.
const runsTable = "runs"

// Dispatcher moves runs along on its own (B1, B66, B71). It follows the record's change feed
// (PostgreSQL LISTEN/NOTIFY), so a run requested, pushed or cancelled through any path reaches
// it after its commit: a waiting run gets its deadline, a queued run is offered to the
// Scheduler, an ended run stops executing and its log followers finish. A deadline is a timer,
// never a poll. At its start it reconciles what a previous server left (B66).
type Dispatcher struct {
	runs       *RunService
	intake     *IntakeService
	executions *ExecutionService
	answers    answerer
	sandboxes  Sandboxes
	logs       *runlog.Logs
	feed       livewire.ChangeFeed
	emitter    wideevent.Emitter
	deadline   time.Duration
	// lookupDeadline bounds one lookup of an answer from the record (B74); lookupTimer arms it,
	// the host's timer when nil, as in production; a lookup test that orders the deadline against
	// the claim fires it itself.
	lookupDeadline time.Duration
	lookupTimer    func(delay time.Duration, work func()) (stop func() bool)
	now            func() time.Time
	afterFunc      func(delay time.Duration, work func()) (stop func() bool)
	// agents execute the runs the record did not answer (B80).
	agents    Agents
	observers []RunObserver
	// parts merges the parts of split runs into them (B138); serving is the context its work runs
	// on, the handling goroutine's, set before anything is dispatched.
	parts    *PartsService
	unitLogs *UnitLogService // nil where no units run is executed
	serving  context.Context //nolint:containedctx // the server's, for work that outlives a change

	mutex     sync.Mutex
	deadlines map[uuid.UUID]armedDeadline
	// generations numbers the schedulings of deadlines (schedule).
	generations uint64
	pending     map[uuid.UUID]bool
	// lookups are the queued runs whose answer from the record (B74) is looked up, lookupOrder the
	// same in queued order, lookingUp how many lookups run; offered are the runs that the record
	// did not answer and that went to the Scheduler.
	lookups     map[uuid.UUID]*lookup
	lookupOrder []*lookup
	lookingUp   int
	// taking are the runs whose intake is being retried (takeRef), true once another was asked for
	// meanwhile.
	taking  map[uuid.UUID]bool
	offered map[uuid.UUID]bool
	// timedQueues are the queued runs whose first read after their queue recorded how long it
	// came after it (run.since_queued), until they end; only runs queued after createdAt are
	// timed, so a restart never reports the wait of a run an earlier process queued.
	timedQueues map[uuid.UUID]bool
	createdAt   time.Time
	// ledAt is when the leading period began, under mutex; retriesFrom reads it (B167).
	ledAt time.Time
	// toOffer are the runs released for their offer, in order; offering says one caller drains it.
	toOffer  []offering
	offering bool
	// deadlineHandled, for tests, is called after a lookup's deadline was handled.
	deadlineHandled func(run uuid.UUID)
	resync          bool
	limitsChanged   bool
	wake            chan struct{}
	work            sync.WaitGroup
	stopped         bool
	// paused is a server that lost its database (B81): it starts nothing and arms no deadline;
	// resumes carries each Resume to the goroutine that handles the changes.
	paused  bool
	hold    hold
	resumes chan resumption
	confirm func(ctx context.Context) error // DispatcherOptions.Confirm
	// established is a dispatcher whose start was reconciled: later resumes are a pause's.
	established bool
	led         bool
	leader      Leadership
	// settling says a settling of kept stages runs (settleStages); settleAgain that one more was
	// asked for meanwhile. Both guarded by mutex.
	settling, settleAgain bool
	// settledIdle, set by tests only, is called once a settling went idle, outside the mutex.
	settledIdle func()
	// reconciled is closed once the reconciliation at the start is done, ended once Run
	// returned; housekeeping waits for the one or the other (B75).
	reconciled chan struct{}
	ended      chan struct{}
	// unread are the runs whose read failed for a while, resyncLater a resynchronisation that
	// did: the one retry timer (retryStop disarms it, retryAttempt counts its rounds) brings them
	// back to handleChanges; maximumUnread bounds unread (readFailed). unreadable are the runs
	// whose read failed for good, each until it is dispatched, unreadableList a list of the open
	// runs that failed for good, until a resynchronisation reads it (readiness).
	unread         map[uuid.UUID]bool
	resyncLater    bool
	retryStop      func() bool
	retryAttempt   int
	maximumUnread  int
	unreadable     map[uuid.UUID]error
	unreadableList error
	readFailures   prometheus.Counter
	expiryRetries  prometheus.Counter
	// limits are the projects' limits and what the split runs' recovery lets of them hold
	// (limits.go); only the loop's goroutine touches it.
	limits projectLimits
}

// DispatcherOptions are the dependencies of a Dispatcher. Every service, Sandboxes, Logs,
// ChangeFeed and Emitter are required; Slots and WaitingDeadline are positive; Now and AfterFunc
// replace the clock in tests. The lookup's deadline always runs on the host's timer (lookupTimer).
type DispatcherOptions struct {
	RunService       *RunService
	IntakeService    *IntakeService
	ExecutionService *ExecutionService
	AnswerService    *AnswerService
	Sandboxes        Sandboxes
	Logs             *runlog.Logs
	ChangeFeed       livewire.ChangeFeed
	Emitter          wideevent.Emitter
	Slots            int
	WaitingDeadline  time.Duration
	Registerer       prometheus.Registerer
	Namespace        string
	Now              func() time.Time
	AfterFunc        func(delay time.Duration, work func()) (stop func() bool)
	// Observers learn of every batch of changed runs after the Dispatcher acted on it, and of
	// every resync (the live figures and the fact records); SlotsChanged, when set, of every
	// change of the slots in use, and must not block.
	Observers    []RunObserver
	SlotsChanged func()
	// LookupDeadline bounds one lookup of an answer from the record; zero is 5 s (B74).
	LookupDeadline time.Duration
	// Agents, when set, execute the runs (the agents' hub, EXECUTION=agent); without them M1's
	// executor does, on ExecutionService, Sandboxes and Slots (B80).
	Agents Agents
	// UnitLogs writes the logs of units runs (B128), nil where none is executed.
	UnitLogs *UnitLogService
	// Mender makes a part's log whole before it is merged (design B163); nil without standbys.
	Mender *LogMender
	// Leadership, when set, leads the dispatcher (B81): it starts paused, its first Resume is the
	// start's reconciliation, and its writes are fenced by the leadership. Without one, Run
	// reconciles at its start and nothing pauses.
	Leadership Leadership
	// Confirm, when set, runs at each Resume after the record was read and before the first
	// dispatch; its failure fails the Resume (B162).
	Confirm func(ctx context.Context) error
}

// hostAfterFunc runs work after delay on the host's clock; its stop is time.Timer's.
func hostAfterFunc(delay time.Duration, work func()) (stop func() bool) {
	return time.AfterFunc(delay, work).Stop
}

// dispatcherParts is the PartsService of a dispatcher of options, whose agents say which logs are
// still owed and are told what split runs have still to bring.
func dispatcherParts(options *DispatcherOptions, agents func() Agents) (*PartsService, error) {
	return NewPartsService(&PartsServiceOptions{
		Mender:     options.Mender,
		LogOwed:    func(run uuid.UUID) bool { return agents().OwesLog(run) },
		Coming:     func(split model.Run, unqueued int, queued []uuid.UUID) { agents().Coming(split, unqueued, queued) },
		RunService: options.RunService, Remote: options.IntakeService.remote, Logs: options.Logs, Emitter: options.Emitter, Leadership: options.Leadership,
	})
}

// NewDispatcher checks the options and builds its Scheduler.
func NewDispatcher(options *DispatcherOptions) (*Dispatcher, error) {
	if options == nil || options.RunService == nil || options.IntakeService == nil || options.ExecutionService == nil || options.AnswerService == nil ||
		(options.Agents == nil && options.Sandboxes == nil) || options.Logs == nil || options.ChangeFeed == nil || options.Emitter == nil ||
		options.WaitingDeadline <= 0 || options.Registerer == nil {
		return nil, errors.New("dispatcher: the services, Sandboxes (without Agents), Logs, ChangeFeed, Emitter, Registerer and a positive WaitingDeadline are required")
	}
	var dispatcher *Dispatcher
	// the agents are set below, before any run is merged
	parts, err := dispatcherParts(options, func() Agents { return dispatcher.agents })
	if err != nil {
		return nil, err
	}
	dispatcher = &Dispatcher{
		runs: options.RunService, intake: options.IntakeService, executions: options.ExecutionService, answers: options.AnswerService,
		sandboxes: options.Sandboxes, parts: parts, unitLogs: options.UnitLogs, serving: context.Background(),
		logs: options.Logs, feed: options.ChangeFeed, emitter: options.Emitter, deadline: options.WaitingDeadline,
		now: options.Now, afterFunc: options.AfterFunc, observers: slices.Clone(options.Observers),
		deadlines: map[uuid.UUID]armedDeadline{}, pending: map[uuid.UUID]bool{}, lookups: map[uuid.UUID]*lookup{}, offered: map[uuid.UUID]bool{}, timedQueues: map[uuid.UUID]bool{}, wake: make(chan struct{}, 1),
		resumes: make(chan resumption), reconciled: make(chan struct{}), ended: make(chan struct{}),
		unread: map[uuid.UUID]bool{}, maximumUnread: maximumUnread, unreadable: map[uuid.UUID]error{},
		readFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.Namespace, Subsystem: "runs", Name: "dispatch_read_failures_total",
			Help: "Reads of the record by the dispatcher that failed for good; their runs wait for the next resynchronisation.",
		}),
		expiryRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.Namespace, Subsystem: "runs", Name: "expiry_retries_total",
			Help: "Takeovers of a waiting run at its deadline that failed for a moment and were tried again (B66).",
		}),
	}
	if dispatcher.now == nil {
		dispatcher.now = time.Now
	}
	dispatcher.createdAt = dispatcher.now()
	dispatcher.leader, dispatcher.led, dispatcher.confirm = options.Leadership, options.Leadership != nil, options.Confirm
	dispatcher.paused = dispatcher.led
	dispatcher.lookupDeadline = cmp.Or(max(options.LookupDeadline, 0), defaultLookupDeadline)
	if dispatcher.afterFunc == nil {
		dispatcher.afterFunc = hostAfterFunc
	}
	dispatcher.agents = options.Agents
	if dispatcher.agents == nil {
		local, err := newLocalAgents(localAgentsOptions{
			executions: options.ExecutionService, sandboxes: options.Sandboxes, logs: options.Logs, emitter: options.Emitter,
			afterFunc: dispatcher.afterFunc, slots: options.Slots, slotsChanged: options.SlotsChanged, goOwned: dispatcher.goOwned,
			redispatch: dispatcher.redispatch,
		})
		if err != nil {
			return nil, err
		}
		if err := registerSchedulerGauges(options.Registerer, options.Namespace, local.scheduler); err != nil {
			return nil, err
		}
		dispatcher.agents = local
	}
	dispatcher.agents.Pause(dispatcher.led)
	dispatcher.agents.Hold(true) // until a resynchronisation releases them (B139)
	options.RunService.OnRedPart(func(split uuid.UUID) { dispatcher.agents.Reddened(split, time.Now()) })
	for _, collector := range []prometheus.Collector{dispatcher.readFailures, dispatcher.expiryRetries} {
		if err := options.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("dispatcher: register metrics: %w", err)
		}
	}
	return dispatcher, nil
}

func registerSchedulerGauges(registerer prometheus.Registerer, namespace string, scheduler *Scheduler) error {
	executing := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "runs", Name: "executing", Help: "Runs executing now, at most the configured runs at once.",
	}, func() float64 {
		executing, _ := scheduler.Counts()
		return float64(executing)
	})
	waiting := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "runs", Name: "waiting_for_slot", Help: "Queued runs waiting for a free slot.",
	}, func() float64 {
		_, waiting := scheduler.Counts()
		return float64(waiting)
	})
	slots := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "runs", Name: "slots", Help: "Runs that may execute at once (RUNS_AT_ONCE).",
	})
	slots.Set(float64(scheduler.Slots()))
	for _, collector := range []prometheus.Collector{executing, waiting, slots} {
		if err := registerer.Register(collector); err != nil {
			return fmt.Errorf("dispatcher: register metrics: %w", err)
		}
	}
	return nil
}

// Run reconciles, then follows the change feed until ctx ends; it waits for the executions it
// started, which end with ctx, before it returns. Run it once.
func (d *Dispatcher) Run(parent context.Context) error {
	// Every goroutine the Dispatcher owns runs on ctx, which ends before Run waits for them, on
	// every way out of Run: a failed reconciliation must not wait on a retry that runs on.
	ctx, cancel := context.WithCancel(parent)
	// The intake's own retries end with the server's stop at once, before Run joins anything that
	// may wait for them (a reconciliation's abandon, B92).
	stopIntake := context.AfterFunc(parent, d.intake.Stop)
	defer func() {
		stopIntake()
		cancel()
		d.stop()
		close(d.ended)
	}()
	if !d.led {
		// Without a leadership the start is its own attempt, with the bound of one.
		attempt, ended := database.BoundContext(ctx, leadership.ResumeAttemptTimeout)
		err := d.establish(attempt, ctx)
		ended()
		if err != nil {
			if parent.Err() != nil {
				return nil // the server stopped while it reconciled; the next start reconciles again
			}
			return err
		}
	}
	d.intake.OnCountWaiting(func(run uuid.UUID) { d.takeLater(ctx, run) })
	defer d.intake.OnCountWaiting(nil)
	handling, stopHandling := context.WithCancel(ctx)
	d.mutex.Lock()
	d.serving = handling
	d.mutex.Unlock()
	handled, executed := make(chan struct{}), make(chan struct{})
	var executionError error
	d.goOwned(func() {
		defer close(handled)
		d.handleChanges(handling)
	})
	d.relistUnitLogs()
	d.goOwned(func() {
		defer close(executed)
		if executionError = d.agents.Run(handling); executionError != nil {
			cancel() // the dispatcher ends with its execution: nothing would run its runs
		}
	})
	err := d.feed.Run(ctx, d.onChange, d.onResync)
	stopHandling()
	<-handled
	<-executed
	if executionError != nil {
		return fmt.Errorf("dispatcher: the execution ended: %w", executionError)
	}
	if errors.Is(err, context.Canceled) && parent.Err() != nil {
		return nil
	}
	return err
}

// ErrNotReconciled is a wait for the reconciliation that the dispatcher ended without.
var ErrNotReconciled = errors.New("the dispatcher stopped before it reconciled")

// AwaitReconciled waits until the reconciliation at the start is done, so nothing of a previous
// server is left that housekeeping could mistake for its own to remove (B66, B75). It answers
// ErrNotReconciled when the dispatcher stopped without it, and ctx's error when ctx ends first.
func (d *Dispatcher) AwaitReconciled(ctx context.Context) error {
	select {
	case <-d.reconciled:
		return nil
	case <-d.ended:
		select {
		case <-d.reconciled:
			return nil
		default:
			return ErrNotReconciled
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stop disarms every deadline, takes no new work and waits for the work the Dispatcher
// started.
func (d *Dispatcher) stop() {
	d.mutex.Lock()
	d.stopped = true
	d.agents.Stop()
	d.intake.Stop()
	for run, armed := range d.deadlines {
		armed.stop()
		delete(d.deadlines, run)
	}
	if d.retryStop != nil {
		d.retryStop()
		d.retryStop = nil
	}
	d.mutex.Unlock()
	d.work.Wait()
}

// goOwned runs work on a goroutine the Dispatcher waits for and that cannot take the process
// down (CON-001, CON-006).
func (d *Dispatcher) goOwned(work func()) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.stopped {
		return
	}
	d.work.Add(1)
	go func() {
		defer d.work.Done()
		defer func() {
			if recovered := recover(); recovered != nil {
				we := wideevent.Begin(d.emitter, "dispatcher.panic")
				we.Failure(fmt.Errorf("panic: %v\n%s", recovered, debug.Stack()))
				we.Emit()
			}
		}()
		work()
	}()
}

// reconcile settles what a previous server left (B66), before anything is dispatched: every
// container and network of a run is removed (none runs yet), and so is every workspace; a
// running run is finished with the verdict its execution kept beside the log, else errored "the
// server restarted"; a waiting run whose push arrived is queued, every other waiting run gets its
// deadline back. Queued runs reach the Scheduler with the feed's first resync.
func (d *Dispatcher) reconcile(ctx, server context.Context) error {
	we := wideevent.Begin(d.emitter, "startup.reconcile")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	// Before any part is recovered: the parts of a split run that ended are cancelled (B138).
	due, err := d.parts.Recover(ctx)
	if err != nil {
		we.Failure(err)
		return err
	}
	failures := d.agents.Reconcile(ctx, server)
	if err := unread(failures); err != nil {
		we.Failure(err)
		return err
	}
	d.submitSplits(due) // the agents know now which logs they owe
	running, err := d.runs.InStates(ctx, model.RunStateRunning)
	if err != nil {
		we.Failure(err)
		return err
	}
	open := slices.Clone(running) // before the runs that are kept or split are left out
	// A run the agents keep waits for its agent (B85, B86); the others are finished as B66 says.
	running = slices.DeleteFunc(running, d.agents.Keeps)
	running = slices.DeleteFunc(running, model.Run.Split) // nothing executes them: their parts do (B136)
	failures = append(failures, d.reconcileRunning(ctx, server, running)...)
	queued, err := d.runs.InStates(ctx, model.RunStateQueued)
	if err != nil {
		we.Failure(err)
		return err
	}
	failures = append(failures, d.intake.ReacceptKept(ctx, append(open, queued...))...)
	failures = append(failures, d.reconcileQueued(ctx, server, queued)...)
	failures = append(failures, d.reconcileKeptStages(ctx, append(running, queued...))...)
	waiting, err := d.runs.InStates(ctx, model.RunStateWaiting)
	if err != nil {
		we.Failure(err)
		return err
	}
	failures = append(failures, d.reconcileWaiting(ctx, server, waiting)...)
	we.Int("reconcile.running_finished", len(running)).Int("reconcile.waiting", len(waiting))
	if err := errors.Join(failures...); err != nil {
		we.Err("reconcile.error", err).Bool("degraded", true)
	}
	we.Success()
	return nil
}

// unread is the failure among the Agents' that leaves them without their record
// (ErrRecordUnread), nil if none does: the others are reported and passed.
func unread(failures []error) error {
	if err := errors.Join(failures...); errors.Is(err, ErrRecordUnread) {
		return err
	}
	return nil
}

// reconcileRunning finishes each run a stopped server left running: with the verdict kept beside
// its log, else errored; the file stays until the record holds the end.
func (d *Dispatcher) reconcileRunning(ctx, server context.Context, running []model.Run) []error {
	var failures []error
	kept := 0
	for _, run := range running {
		recovered, found := loadOutcome(d.logs.Directory(run.ID))
		if found {
			kept++
		} else {
			recovered = keptOutcome{Outcome: model.Errored(model.SummaryServerRestarted)}
		}
		if err := d.finishRecovered(ctx, server, run, recovered); err != nil {
			failures = append(failures, err)
		}
	}
	wideevent.FromContext(ctx).Int("reconcile.running_with_verdict", kept)
	return failures
}

// finishRecovered writes a recovered verdict to the record in one bounded attempt and removes its
// file; a failed write leaves the file and is retried while the server lives (finishLater).
func (d *Dispatcher) finishRecovered(ctx, server context.Context, ended model.Run, recovered keptOutcome) error {
	run := ended.ID
	attempt, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	_, err := d.runs.FinishRecovered(attempt, run, recovered.Outcome, recovered.stages())
	switch {
	case errors.Is(err, model.ErrConflict):
		// The run ended meanwhile; cancelled, it takes the kept stages beside its cancel (B8).
		return d.executions.settleKeptStages(ctx, run, recovered)
	case err != nil:
		// The file a stopped server left may never have been synced: it carries the verdict
		// while the write is retried (B66).
		d.executions.keepOutcome(ctx, d.logs.Directory(run), err)
		d.goOwned(func() { d.finishLater(server, ended, recovered) })
		return err
	}
	removeOutcome(d.logs.Directory(run))
	return nil
}

// reconcileQueued finishes each queued run whose execution decided a verdict (a setup that
// failed) that the record never got; the others reach the Scheduler with the first resync.
func (d *Dispatcher) reconcileQueued(ctx, server context.Context, queued []model.Run) []error {
	var failures []error
	kept := 0
	for _, run := range queued {
		recovered, found := loadOutcome(d.logs.Directory(run.ID))
		if !found {
			continue
		}
		kept++
		if err := d.finishRecovered(ctx, server, run, recovered); err != nil {
			failures = append(failures, err)
		}
	}
	wideevent.FromContext(ctx).Int("reconcile.queued_with_verdict", kept)
	return failures
}

// reconcileKeptStages writes the stages a stopped server kept in the outcome files of cancelled
// runs, which the record refused while it was down (recordCancelledStages), through the same
// guarded update, and removes each file the record took; a refused one waits for the next contact
// with the record. A file of a run the record holds as finished is a leftover and goes. The
// running and queued runs' files are their verdicts (reconcileRunning, reconcileQueued).
func (d *Dispatcher) reconcileKeptStages(ctx context.Context, open []model.Run) []error {
	files, err := filepath.Glob(filepath.Join(d.logs.Root(), "*", outcomeFile))
	if err != nil {
		return []error{err}
	}
	handled := map[uuid.UUID]bool{}
	for _, run := range open {
		handled[run.ID] = true
	}
	var failures []error
	settled := 0
	for _, file := range files {
		id, err := uuid.Parse(filepath.Base(filepath.Dir(file)))
		if err != nil || handled[id] {
			continue
		}
		kept, found := loadOutcome(filepath.Dir(file))
		if !found {
			continue
		}
		if err := d.executions.settleKeptStages(ctx, id, kept); err != nil {
			failures = append(failures, err)
			continue
		}
		settled++
	}
	wideevent.FromContext(ctx).Int("reconcile.kept_stages", settled)
	return failures
}

// reconcileWaiting queues each waiting run whose push landed and gives every other its deadline;
// a run with ref gets its deadline and its intake, as at its request (B92).
func (d *Dispatcher) reconcileWaiting(ctx, server context.Context, waiting []model.Run) []error {
	var failures []error
	queued, ended := 0, 0
	for _, run := range waiting {
		if !run.Pushed {
			d.dispatch(server, run) // its deadline and its intake outlive the attempt
			continue
		}
		decided, err := d.intake.Reconcile(ctx, run)
		var maintenance *model.MaintenanceError
		switch {
		case decided.Queued():
			queued++
		case decided.Ended():
			ended++ // its intake ended it: no deadline, nothing to try again
		case err == nil, errors.Is(err, ErrPushInFlight), errors.Is(err, ErrPushKept):
			d.arm(server, run)
		case planningFailed(err):
			// Its planning is tried again with backoff, as after its push (B143), not only when
			// its deadline runs out.
			d.arm(server, run)
			d.takeLater(server, run.ID)
		case errors.As(err, &maintenance):
			// A collection's window put the intake off: no failure, the deadline moves past the
			// window's end (B117).
			run.MaintenanceUntil = &maintenance.Until
			d.arm(server, run)
		default:
			// A failed intake keeps the run's deadline too: its expiry takes the landed push again or
			// cancels the run, so no run stays waiting without a deadline until the next start (B66).
			d.arm(server, run)
			failures = append(failures, err)
		}
	}
	wideevent.FromContext(ctx).Int("reconcile.waiting_queued", queued).Int("reconcile.waiting_ended", ended)
	return failures
}

// finishLater writes a recovered verdict to the record with backoff while the server lives, and
// removes its file once the record holds it (B66).
func (d *Dispatcher) finishLater(ctx context.Context, ended model.Run, recovered keptOutcome) {
	run := ended.ID
	we := wideevent.Begin(d.emitter, "startup.finish_recovered")
	defer we.Emit()
	we.UUID("run.id", run)
	attempts, err := retry(ctx, func() error {
		if err := awaitLeader(ctx, d.leader); err != nil {
			return err
		}
		fenced, release := fence(wideevent.NewContext(ctx, we), d.leader)
		defer release()
		attempt, cancel := context.WithTimeout(fenced, recordAttemptTimeout)
		defer cancel()
		_, err := d.runs.FinishRecovered(attempt, run, recovered.Outcome, recovered.stages())
		return err
	}, finalError)
	we.Int("run.finish_attempts", attempts)
	switch {
	case errors.Is(err, model.ErrConflict):
		if err := d.executions.settleKeptStages(wideevent.NewContext(ctx, we), run, recovered); err != nil {
			we.Err("run.stages_error", err).Bool("degraded", true)
		}
	case err != nil:
		we.Failure(err)
		return
	default:
		removeOutcome(d.logs.Directory(run))
	}
	d.logs.End(run) // a units run's readers ask the record (B128)
	we.Success()
}

// leftoverRetryCap bounds the wait between two attempts to remove a leftover sandbox.
const leftoverRetryCap = 5 * time.Minute

// backoff is the wait before attempt (1, 2, ...): exponential with jitter, capped.
func backoff(attempt int) time.Duration {
	wait := min(retryFirst<<min(attempt-1, 8), leftoverRetryCap)
	return wait + rand.N(wait/5+1) //nolint:gosec // G404: jitter needs no cryptographic randomness
}

// Slots answers the slots in use, by runs and by leftovers the runtime keeps, and their total.
func (d *Dispatcher) Slots() (inUse, total int) {
	return d.agents.Slots()
}

// OwesLog says whether an agent may still send bytes of the ended run's log (Agents.OwesLog).
func (d *Dispatcher) OwesLog(run uuid.UUID) bool { return d.agents.OwesLog(run) }

// SettleSplit has an ended split run's merge look at it: its log is ended there (design B163).
func (d *Dispatcher) SettleSplit(run uuid.UUID) { d.submitSplit(run) }

// Ready says whether the dispatcher runs with all of its slots: not while a leftover sandbox
// the runtime did not remove holds one, or while the runtime cannot be asked for them (Agents),
// or while a read of the record failed for good (readiness, design B66).
func (d *Dispatcher) Ready(context.Context) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if err := d.agents.Ready(); err != nil {
		return err
	}
	if d.unreadableList != nil {
		return fmt.Errorf("the read of the open runs failed for good; they wait for the next resynchronisation: %w", d.unreadableList)
	}
	if err := unreadableReport(d.unreadable); err != nil {
		return fmt.Errorf("a read of the record failed for good; its runs wait for their next change or resynchronisation: %w", err)
	}
	return nil
}

// Pause stops dispatching while the server lost its database (B81): no run starts, every
// waiting deadline is disarmed and none is armed. Runs executing go on; their verdicts wait for
// the record (ExecutionService). Resume undoes it.
func (d *Dispatcher) Pause() {
	d.mutex.Lock()
	d.paused = true
	for run, armed := range d.deadlines {
		armed.stop()
		delete(d.deadlines, run)
	}
	d.mutex.Unlock()
	d.hold.pause(d.agents)
}

// Resume reconciles from the record and dispatches (B81): the first time as at a start (B66), after
// a pause without removing a sandbox and without the runs this server executes, since nothing of
// them stopped. It runs on the goroutine that handles the changes, so no change is handled halfway
// through it, on ctx: the leadership's attempt, which a loss of the lock session or the attempt's
// bound ends. Resume waits for that work to end even when ctx ended, so no reconciliation of a
// given-up attempt outlives it, and the dispatcher stays paused unless the attempt succeeded.
func (d *Dispatcher) Resume(ctx context.Context) error {
	request := resumption{ctx: ctx, done: make(chan error, 1)}
	select {
	case d.resumes <- request:
	case <-ctx.Done():
		return fmt.Errorf("resume the dispatcher: %w", ctx.Err())
	}
	return <-request.done
}

// resumption is a Resume the handling goroutine runs: on the attempt's context, answered on done.
type resumption struct {
	ctx  context.Context //nolint:containedctx // the attempt's context travels to the goroutine that runs it, which owns no other
	done chan error
}

// establish is Resume's work, a unit of work with its own wide event; server is the dispatcher's
// own context, for the deadlines and retries that outlive the attempt.
func (d *Dispatcher) establish(ctx, server context.Context) error {
	we := wideevent.Begin(d.emitter, "leadership.reconcile")
	defer we.Emit()
	d.mutex.Lock()
	first := !d.established
	d.paused = false
	d.ledAt = d.now()
	d.mutex.Unlock()
	d.intake.NewPeriod()
	we.Bool("reconcile.first", first)
	var err error
	if first {
		err = d.reconcile(ctx, server)
	} else {
		err = d.reconcileAfterPause(wideevent.NewContext(ctx, we), server)
	}
	if err == nil && d.confirm != nil {
		err = d.confirm(ctx) // begins after the record was read
	}
	if err == nil {
		err = ctx.Err() // a given-up attempt dispatches nothing
	}
	if err != nil {
		d.Pause()
		we.Failure(err)
		return err
	}
	d.mutex.Lock()
	d.established = true
	d.mutex.Unlock()
	if first {
		close(d.reconciled) // housekeeping may go now (B75)
	}
	d.agents.Pause(false)
	d.hold.lead()
	d.startLookups(server)
	if d.led || !first {
		// A resume reads the open runs again and releases the Agents (B139); at a start without
		// a leadership the feed's first resynchronisation does.
		d.onResync()
	}
	we.Success()
	return nil
}

// reconcileAfterPause is reconcile without the sandboxes' removal and without the runs this
// server executes: they ran on through the pause.
func (d *Dispatcher) reconcileAfterPause(ctx, server context.Context) error {
	we := wideevent.FromContext(ctx)
	due, err := d.parts.Recover(ctx)
	if err != nil {
		return err
	}
	failures := d.agents.Resumed(ctx)
	if err := unread(failures); err != nil {
		return err
	}
	d.submitSplits(due)
	executing := d.agents.Executing()
	elsewhere := func(runs []model.Run) []model.Run {
		return slices.DeleteFunc(runs, func(run model.Run) bool { return slices.Contains(executing, run.ID) })
	}
	running, err := d.runs.InStates(ctx, model.RunStateRunning)
	if err != nil {
		return err
	}
	// A run the Agents keep waits for its agent (B85, B86), as at the start.
	running = slices.DeleteFunc(elsewhere(running), d.agents.Keeps)
	running = slices.DeleteFunc(running, model.Run.Split)
	failures = append(failures, d.reconcileRunning(ctx, server, running)...)
	queued, err := d.runs.InStates(ctx, model.RunStateQueued)
	if err != nil {
		return err
	}
	failures = append(failures, d.reconcileQueued(ctx, server, elsewhere(queued))...)
	waiting, err := d.runs.InStates(ctx, model.RunStateWaiting)
	if err != nil {
		return err
	}
	failures = append(failures, d.reconcileWaiting(ctx, server, waiting)...)
	we.Int("reconcile.executing", len(executing)).Int("reconcile.running_finished", len(running))
	if failed := errors.Join(failures...); failed != nil {
		we.Err("reconcile.error", failed).Bool("degraded", true)
	}
	return nil
}

// onChange notes a changed run for the handling goroutine; the feed's callbacks must return at
// once.
func (d *Dispatcher) onChange(change livewire.Change) {
	if change.Table == projectsTable { // a project's limit may have changed (B139)
		d.mutex.Lock()
		d.limitsChanged = true
		d.mutex.Unlock()
		d.signal()
	}
	if change.Table == unitsTable {
		d.unitsChanged(change.Partition)
		return
	}
	if change.Table != runsTable {
		return
	}
	run, err := uuid.Parse(change.ID)
	if err != nil {
		return
	}
	d.mutex.Lock()
	d.pending[run] = true
	d.mutex.Unlock()
	d.signal()
}

// onResync asks for every open run to be read again: changes may have been missed.
func (d *Dispatcher) onResync() {
	d.mutex.Lock()
	d.resync = true
	d.mutex.Unlock()
	d.signal()
}

func (d *Dispatcher) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// handleChanges handles what onChange and onResync noted, one batch at a time, until ctx ends.
func (d *Dispatcher) handleChanges(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case request := <-d.resumes:
			request.done <- d.establish(request.ctx, ctx)
			continue
		case <-d.wake:
		}
		d.mutex.Lock()
		pending, resync, limitsChanged := d.pending, d.resync, d.limitsChanged
		d.pending, d.resync, d.limitsChanged = map[uuid.UUID]bool{}, false, false
		d.mutex.Unlock()
		switch {
		case resync:
			d.resynchronise(ctx)
		case limitsChanged:
			d.readLimitsChange(ctx)
		}
		d.handleAll(ctx, slices.Collect(maps.Keys(pending)))
	}
}

// settleStages writes the stages of cancelled runs that wait in their outcome files for the
// record (ExecutionService.settleCancelled) on a goroutine of its own, one settling at a time: it
// costs one bounded attempt per pending run, which no execution, change or resync waits for. A
// request while one runs makes it run once more. Cheap while none are pending.
func (d *Dispatcher) settleStages(ctx context.Context) {
	if !d.executions.stagesPending() {
		return
	}
	d.mutex.Lock()
	if d.settling {
		d.settleAgain = true
		d.mutex.Unlock()
		return
	}
	d.settling = true
	d.mutex.Unlock()
	d.goOwned(func() {
		idle := false
		defer func() {
			if idle {
				return
			}
			// A panic ended the settling (goOwned records it): the next request starts another.
			d.mutex.Lock()
			d.settling, d.settleAgain = false, false
			d.mutex.Unlock()
		}()
		for !idle {
			// Fenced (B81): a pause ends the pass, and the resume's resynchronisation asks again.
			fenced, release := fence(ctx, d.leader)
			d.executions.settleCancelled(fenced)
			release()
			// The settling looks for more work and goes idle in one critical section: a request
			// either comes before it and runs another pass, or after it and starts a settling.
			d.mutex.Lock()
			idle = !d.settleAgain
			d.settleAgain = false
			d.settling = !idle
			d.mutex.Unlock()
		}
		if d.settledIdle != nil {
			d.settledIdle()
		}
	})
}

// settleOwed takes up what was left while the change feed was away: the feed is back, so is the
// record. Stages it refused while down go now (B8), and the owed logs of units runs are listed
// (B128).
func (d *Dispatcher) settleOwed(ctx context.Context) {
	d.settleStages(ctx)
	d.relistUnitLogs()
}

// resynchronise reads every waiting and queued run again, and every run this server executes
// or whose log someone follows, so an end missed while the feed reconnected still stops an
// execution and ends the log's followers (a unit of work of its own).
func (d *Dispatcher) resynchronise(ctx context.Context) {
	for _, observer := range d.observers {
		observer.Resync(ctx) // each a unit of work of its own, whatever the reads below find
	}
	d.settleOwed(ctx)
	we := wideevent.Begin(d.emitter, "run.resync")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	splitError, read := d.recoverWithinLimits(ctx)
	if !read {
		return
	}
	// A failed read is tried again with the next retry round (readFailed), never in place: change
	// handling goes on meanwhile. Each page is bounded, not the whole list: a long backlog on a
	// slow database still completes.
	open, err := d.runs.InStatesEachPageWithin(ctx, withinAttempt, model.RunStateWaiting, model.RunStateQueued)
	if err != nil {
		we.Failure(err)
		d.heldReadFailed(ctx, err)
		return
	}
	// The open runs were read: the list is answered, and every run read here is dispatched below,
	// which ends its report. A watched run whose read fails for good below reports it again.
	d.mutex.Lock()
	d.unreadableList = nil
	d.mutex.Unlock()
	slices.SortFunc(open, func(left, right model.Run) int { return queuedAt(left).Compare(queuedAt(right)) })
	for _, run := range open {
		if splitError != nil && run.IsPart() {
			continue // its split run may have been cancelled: the retry offers it
		}
		d.dispatch(ctx, run)
	}
	watched := d.watched(open)
	answered := true
	for _, id := range watched {
		run, err := d.byID(ctx, id)
		if err != nil {
			we.Err("resync.error", err)
			d.readFailed(ctx, err, false, id)
			answered = false
			continue
		}
		d.dispatch(ctx, *run)
	}
	if splitError != nil {
		// reported once: a failure above has been already, unless a retry is what it needs
		if answered || transientFailure(splitError) {
			d.readFailed(ctx, splitError, true)
		}
		answered = false
	}
	if answered {
		d.readsAnswered()
	}
	d.releaseBehind(open)
	we.Int("runs.open", len(open)).Int("runs.watched", len(watched)).Success()
}

// resumeSplits recovers the split runs at a resynchronisation, and says whether it did. A paused
// server writes nothing (B81), so its resume does it instead, and a pause ends this one.
func (d *Dispatcher) resumeSplits(ctx context.Context) (recovered bool, err error) {
	d.mutex.Lock()
	paused := d.paused
	d.mutex.Unlock()
	if paused {
		return false, nil
	}
	fenced, release := fence(ctx, d.leader)
	defer release()
	if err := d.recoverSplits(fenced); err != nil {
		wideevent.FromContext(ctx).Err("resync.split_error", err)
		return false, err
	}
	return true, nil
}

// recoverSplits cancels the parts of split runs that ended while nobody looked and submits the
// split runs whose parts ended meanwhile (B138).
func (d *Dispatcher) recoverSplits(ctx context.Context) error {
	due, err := d.parts.Recover(ctx)
	if err != nil {
		return err
	}
	d.submitSplits(due)
	return nil
}

func (d *Dispatcher) submitSplits(parents []uuid.UUID) {
	for _, parent := range parents {
		d.submitSplit(parent)
	}
}

// readLimitsChange reads the projects' limits after a change of a project, a unit of work of its
// own.
func (d *Dispatcher) readLimitsChange(ctx context.Context) {
	we := wideevent.Begin(d.emitter, "run.limits")
	defer we.Emit()
	if limits, read := d.readLimits(wideevent.NewContext(ctx, we)); read {
		d.applyLimits(limits)
		we.Success()
	}
}

// heldReadFailed reports the failed read of the limits or of the open runs. Without them the
// Agents stay held (B139), so also one that failed for good is tried again.
func (d *Dispatcher) heldReadFailed(ctx context.Context, err error) {
	d.readFailed(ctx, err, true)
	if ctx.Err() == nil && !transientFailure(err) {
		d.retryLater(true)
	}
}

// readLimits reads the projects' limits of runs executing at once (B139). A failed read leaves
// the former ones and asks for a resynchronisation.
func (d *Dispatcher) readLimits(ctx context.Context) (map[uuid.UUID]int, bool) {
	read, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	limits, err := d.runs.ProjectLimits(read)
	if err != nil {
		wideevent.FromContext(ctx).Failure(err)
		d.heldReadFailed(ctx, err)
		return nil, false
	}
	return limits, true
}

// watched are the runs a resynchronisation reads one by one besides the open ones: those this
// server executes, those whose log someone follows, those that wait for their origin's fetch, so
// one that ended unseen drops its wait, and those whose read failed for good (the
// dispatcher's or an execution's), so a run that ended while the feed reconnected ends its report.
// Each once, none of open.
func (d *Dispatcher) watched(open []model.Run) []uuid.UUID {
	seen := make(map[uuid.UUID]bool, len(open))
	for _, run := range open {
		seen[run.ID] = true
	}
	d.mutex.Lock()
	failed := slices.Collect(maps.Keys(d.unreadable))
	d.mutex.Unlock()
	var watched []uuid.UUID
	for _, ids := range [][]uuid.UUID{d.agents.Executing(), d.logs.Followed(), d.intake.AwaitingCommit(), failed, d.agents.Unreadable()} {
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				watched = append(watched, id)
			}
		}
	}
	return watched
}

// handleAll reads the changed runs, each a unit of work of its own, and acts on them oldest first,
// so queued runs get the free slots in the order they were queued (B71).
func (d *Dispatcher) handleAll(ctx context.Context, ids []uuid.UUID) {
	runs := make([]model.Run, 0, len(ids))
	answered := true
	for _, id := range ids {
		run, err := d.read(ctx, id)
		if err != nil {
			answered = false
			continue
		}
		runs = append(runs, run)
	}
	if answered && len(ids) > 0 {
		d.readsAnswered()
	}
	slices.SortFunc(runs, func(left, right model.Run) int { return queuedAt(left).Compare(queuedAt(right)) })
	for _, run := range runs {
		d.dispatch(ctx, run)
	}
	for _, observer := range d.observers {
		observer.Observe(ctx, runs)
	}
}

// read reads one changed run (a unit of work of its own); a failed read goes to readFailed.
func (d *Dispatcher) read(ctx context.Context, id uuid.UUID) (model.Run, error) {
	we := wideevent.Begin(d.emitter, "run.change")
	defer we.Emit()
	we.UUID("run.id", id)
	ctx = wideevent.NewContext(ctx, we)
	read, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	run, readAt, err := d.runs.ByIDAt(read, id)
	if err != nil {
		we.Failure(err)
		d.readFailed(ctx, err, false, id)
		return model.Run{}, err
	}
	we.String("run.state", string(run.State))
	if run.State == model.RunStateQueued && run.QueuedAt != nil && run.QueuedAt.After(d.createdAt) && d.firstReadOfQueue(run.ID) {
		// The change feed's delivery and this read, from the queue's commit to the read, both by
		// the database's clock: B99's queue stage before the answer lookup, once per run. Which
		// runs are timed compares the database's clock with the server's start, both the host's.
		we.Duration("run.since_queued", readAt.Sub(*run.QueuedAt))
	}
	we.Success()
	return *run, nil
}

// firstReadOfQueue says whether this is the first read of the queued run since its queue.
func (d *Dispatcher) firstReadOfQueue(run uuid.UUID) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.timedQueues[run] {
		return false
	}
	d.timedQueues[run] = true
	return true
}

// withinAttempt is ctx within recordAttemptTimeout.
func withinAttempt(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, recordAttemptTimeout)
}

// byID reads one run within recordAttemptTimeout: a hung statement must not hold the
// dispatcher.
func (d *Dispatcher) byID(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	read, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	return d.runs.ByID(read, id)
}

// queuedAt is when a run was queued, or requested before that.
func queuedAt(run model.Run) time.Time {
	if run.QueuedAt != nil {
		return *run.QueuedAt
	}
	return run.CreatedAt
}

// dispatch acts on a run's state; the run was read, so a read of it that failed for good is
// answered.
func (d *Dispatcher) dispatch(ctx context.Context, run model.Run) {
	d.mutex.Lock()
	delete(d.unreadable, run.ID)
	d.mutex.Unlock()
	if run.State != model.RunStateWaiting {
		d.intake.LeftWaiting(run.ID)
	}
	d.writeUnitLog(run) // before the switch ends the log's followers
	if run.ParentRun != nil && !run.SplitRedAt.IsZero() {
		// Before the offer, whose answer lookup may take long, and before a withdrawal frees a slot.
		d.agents.Reddened(*run.ParentRun, run.SplitRedAt)
	}
	switch run.State {
	case model.RunStateWaiting:
		d.arm(ctx, run)
		if !run.Pushed {
			d.takeRef(ctx, run)
		}
	case model.RunStateQueued:
		d.disarm(run.ID)
		if d.agents.Held(run.ID) {
			// Its old sandbox is still being removed: a new one would share its labels and name.
			return
		}
		d.offer(ctx, run)
	case model.RunStateFinished, model.RunStateCancelled:
		d.disarm(run.ID)
		d.forget(run.ID)
		d.agents.Withdraw(run)
		// a units run's readers ask the record (B128); a split run's log is ended by its merge's
		// worker, once what it begins with stands
		if !run.Split() {
			d.logs.End(run.ID)
		}
		// The record took a run's end: stages it refused earlier go now (B8).
		d.settleStages(ctx)
	case model.RunStateRunning:
	}
	d.mergeParts(run)
}

// mergeParts submits the split run a change concerns (B138): a split run that runs or was
// cancelled, and the parent of a part that ended and is not merged.
func (d *Dispatcher) mergeParts(run model.Run) {
	switch {
	case run.Split() && (run.State == model.RunStateRunning || run.State.Ended()):
		d.submitSplit(run.ID)
	case run.Unmerged():
		d.submitSplit(*run.ParentRun)
	}
}

func (d *Dispatcher) submitSplit(parent uuid.UUID) {
	d.mutex.Lock()
	serving := d.serving
	d.mutex.Unlock()
	d.parts.Submit(serving, parent, d.goOwned)
}

// answerer answers a queued run from the record (AnswerService); claim decides once whether the
// answer may move the run.
type answerer interface {
	Answer(ctx context.Context, run model.Run, claim func() bool) bool
}

// The lookups of answers from the record (B74): at most lookupsAtOnce at a time, each bounded by
// the Dispatcher's lookup deadline (defaultLookupDeadline), after which the run is offered as if
// the record had no answer; a run queued while maximumLookupBacklog lookups wait gets none.
const (
	lookupsAtOnce         = 8
	maximumLookupBacklog  = 1000
	defaultLookupDeadline = 5 * time.Second
)

// lookup is a queued run whose answer from the record is looked up.
type lookup struct {
	run      model.Run
	started  bool
	decision lookupDecision
	done     bool // the lookup concluded: answered, not, or given up at its deadline
	answered bool
	ended    bool    // the run ended meanwhile: it is not offered
	release  *uint64 // set on the mark releaseBehind puts in the order, which has no run
}

// lookupDecision is the one decision of a lookup, taken once: the answer moves the run, or the
// deadline gave it to the executor. Whichever is first wins; the other does nothing.
type lookupDecision int

const (
	undecided lookupDecision = iota
	answering
	givenUp
)

// offer hands a queued run to the Scheduler, after the record had its one chance to answer it
// (B74). The lookups run on goroutines of their own, at most lookupsAtOnce, so a slow runtime or
// database never holds the dispatcher, and a full backlog skips the lookup. At its deadline a
// lookup that has not begun its answer is given up and the run offered; one that began it is
// waited for, and the run is offered only if the answer changed nothing: each run is decided once
// (claim). The runs are offered in the order they were queued (B71), by one drainer at a time
// (drainOffers), each once the lookups of every older run concluded: a younger run whose lookup
// ended first never takes the slot of an older one. A run offered again by a resync while it is
// looked up is not offered; one whose lookup found no answer is offered as before.
func (d *Dispatcher) offer(ctx context.Context, run model.Run) {
	d.mutex.Lock()
	if d.offered[run.ID] {
		d.toOffer = append(d.toOffer, offering{run: run})
		d.mutex.Unlock()
		d.drainOffers()
		return
	}
	if _, looking := d.lookups[run.ID]; looking {
		d.mutex.Unlock()
		return
	}
	added := &lookup{run: run}
	waiting := 0
	for _, pending := range d.lookupOrder {
		if !pending.started {
			waiting++
		}
	}
	if waiting >= maximumLookupBacklog {
		added.started, added.done = true, true // no lookup: the run executes, in its turn
	}
	d.lookups[run.ID] = added
	d.insertLookup(added)
	d.releaseLookups()
	d.mutex.Unlock()
	d.drainOffers()
	d.startLookups(ctx)
}

// insertLookup puts a lookup at its place in the order; the caller holds the mutex.
func (d *Dispatcher) insertLookup(added *lookup) {
	position, _ := slices.BinarySearchFunc(d.lookupOrder, added, compareLookups)
	d.lookupOrder = slices.Insert(d.lookupOrder, position, added)
}

func compareLookups(left, right *lookup) int {
	if order := queuedAt(left.run).Compare(queuedAt(right.run)); order != 0 {
		return order
	}
	return slices.Compare(left.run.ID[:], right.run.ID[:])
}

// startLookups starts the oldest lookups not started yet, as far as lookupsAtOnce allows, and
// none while the server is paused (B81): a lookup reads the record and its answer writes it, so
// they wait for the resume, which starts them. A lookup under way at a pause fails or runs into
// its deadline and its run executes once the server leads again; an answer whose write was in
// flight committed or never will before the resume reconciles, and the executor skips a run
// that is no longer queued.
func (d *Dispatcher) startLookups(ctx context.Context) {
	d.mutex.Lock()
	var starting []*lookup
	for _, waiting := range d.lookupOrder {
		if d.lookingUp >= lookupsAtOnce || d.paused {
			break
		}
		if !waiting.started {
			waiting.started = true
			d.lookingUp++
			starting = append(starting, waiting)
		}
	}
	d.mutex.Unlock()
	for _, started := range starting {
		d.goOwned(func() { d.lookUp(ctx, started) })
	}
}

// lookUp asks the record for the run's answer. Whatever way it ends (an answer, none, a failure,
// a panic) the lookup concludes and the next ones start. Its deadline gives the run up unless the
// answer was claimed first.
func (d *Dispatcher) lookUp(ctx context.Context, current *lookup) {
	answered := false
	arm := d.lookupTimer
	if arm == nil {
		arm = hostAfterFunc
	}
	stopDeadline := arm(d.lookupDeadline, func() { d.goOwned(func() { d.giveUp(current) }) })
	defer func() {
		stopDeadline()
		d.mutex.Lock()
		d.lookingUp--
		d.mutex.Unlock()
		d.conclude(current, answered)
		d.startLookups(ctx)
	}()
	fenced, release := fence(ctx, d.leader) // a pause ends the lookup and its answer's write (B81)
	defer release()
	bounded, cancel := context.WithTimeout(fenced, d.lookupDeadline)
	defer cancel()
	answered = d.answers.Answer(bounded, current.run, func() bool { return d.decide(current, answering) })
}

// decide takes the lookup's one decision; false when the other was taken first.
func (d *Dispatcher) decide(current *lookup, decision lookupDecision) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if current.decision != undecided {
		return false
	}
	current.decision = decision
	return true
}

// giveUp is a lookup's deadline: a run whose answer was not claimed yet goes to the executor.
func (d *Dispatcher) giveUp(current *lookup) {
	if d.decide(current, givenUp) {
		d.conclude(current, false)
	}
	if d.deadlineHandled != nil {
		d.deadlineHandled(current.run.ID)
	}
}

// conclude ends a lookup once, answered or not, and offers the runs it held back.
func (d *Dispatcher) conclude(current *lookup, answered bool) {
	d.mutex.Lock()
	if current.done {
		d.mutex.Unlock()
		return
	}
	current.done, current.answered = true, answered
	d.releaseLookups()
	d.mutex.Unlock()
	d.drainOffers()
}

// releaseLookups takes the concluded lookups at the head of the order and queues the runs among
// them for their offer; the caller holds the mutex.
func (d *Dispatcher) releaseLookups() {
	for len(d.lookupOrder) > 0 && d.lookupOrder[0].done {
		head := d.lookupOrder[0]
		d.lookupOrder = d.lookupOrder[1:]
		if head.release != nil {
			d.toOffer = append(d.toOffer, offering{release: head.release})
			continue
		}
		delete(d.lookups, head.run.ID)
		if !head.answered && !head.ended {
			d.offered[head.run.ID] = true
			d.toOffer = append(d.toOffer, offering{run: head.run})
		}
	}
}

// drainOffers offers the queued runs to the Scheduler in the order they were queued for it. One
// caller drains at a time; the others leave their runs to it, so no younger run is offered
// before an older one that was released first.
func (d *Dispatcher) drainOffers() {
	d.mutex.Lock()
	if d.offering {
		d.mutex.Unlock()
		return
	}
	d.offering = true
	d.mutex.Unlock()
	drained := false
	defer func() {
		if !drained { // a panic in Offer: the next caller drains, or every later run waits for ever
			d.mutex.Lock()
			d.offering = false
			d.mutex.Unlock()
		}
	}()
	for {
		d.mutex.Lock()
		if len(d.toOffer) == 0 {
			// Ends in the same hold of the lock that saw nothing left: a run queued after it
			// finds no drainer and drains itself.
			d.offering, drained = false, true
			d.mutex.Unlock()
			return
		}
		next := d.toOffer[0]
		d.toOffer = d.toOffer[1:]
		d.mutex.Unlock()
		if next.release != nil {
			d.hold.release(d.agents, *next.release)
			continue
		}
		d.agents.Offer(next.run, queuedAt(next.run))
	}
}

// forget drops what offer noted about an ended run; a lookup still under way is not offered.
func (d *Dispatcher) forget(run uuid.UUID) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	delete(d.offered, run)
	delete(d.timedQueues, run)
	if pending, found := d.lookups[run]; found {
		pending.ended = true
	}
}

// Woken takes the intakes of the runs that wait for a commit again: a fetch of their origin ended
// (B113).
func (d *Dispatcher) Woken(runs []uuid.UUID) {
	d.mutex.Lock()
	server := d.serving
	d.mutex.Unlock()
	for _, id := range runs {
		d.takeLater(server, id)
	}
}

// takeLater takes the intake of a waiting run once nobody holds it: of a landed push whose count
// found no free count (B92), or of a run whose origin was fetched (B113), which an intake under
// way may not have seen. As a run with ref's, until the run's deadline.
func (d *Dispatcher) takeLater(ctx context.Context, id uuid.UUID) {
	d.intake.AfterPush(id, func() {
		d.goOwned(func() {
			var current *model.Run
			_, err := retry(ctx, func() error {
				read, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
				defer cancel()
				var err error
				current, err = d.runs.ByID(read, id)
				return err
			}, finalError)
			switch {
			case err == nil && current.State == model.RunStateWaiting:
				d.takeRef(ctx, *current)
			case err == nil:
				d.intake.LeftWaiting(id)
			}
		})
	})
}

// takeRef starts the intake of a waiting run with ref (B92), or of a landed push whose count found
// no free count, a unit of work of its own on a goroutine of the Dispatcher's: the commit of a
// request brought it here through the feed, so the request itself never counts. An intake that fails (the record or git for a moment) is tried
// again with backoff until the run's deadline, which then takes it again or ends it (B66). An
// intake of the run already under way decides it (ErrPushInFlight).
//
// A run whose retry is running already is noted: a wake that came after the running intake's
// look would be lost otherwise, so that retry takes the intake once more when it is over.
func (d *Dispatcher) takeRef(server context.Context, run model.Run) {
	if !d.own(run.ID) {
		return // its one retry runs already, in a pause too: that one sees to this asking
	}
	d.goOwned(func() {
		defer func() {
			if d.disown(run.ID) {
				d.takeLater(server, run.ID) // which reads the run again: one that moved on ends there
			}
		}()
		we := wideevent.Begin(d.emitter, "run.intake")
		defer we.Emit()
		we.UUID("run.id", run.ID)
		outcome, attempts, err := d.takeRefWithin(wideevent.NewContext(server, we), run)
		if attempts > 1 {
			we.Int("run.intake_attempts", attempts)
		}
		switch {
		case errors.Is(err, ErrPushInFlight):
			we.String("run.intake", "under way").Success()
		case errors.Is(err, ErrAwaitsOrigin):
			we.String("run.intake", "waits for the origin").Success()
		case errors.Is(err, model.ErrConflict):
			we.String("run.intake", "the run moved on").Success()
		case err != nil:
			we.Failure(err)
		case outcome.Run == nil:
			// a landed push's intake without its snapshot: the run waits on, for its deadline
			we.String("run.intake", "no push found").Success()
		default:
			we.String("run.intake", "decided").Success()
		}
	})
}

// own takes the run's intake retry, false while another has it, which is then noted; disown
// gives the retry back and says whether it was asked for meanwhile.
func (d *Dispatcher) own(run uuid.UUID) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if _, owned := d.taking[run]; owned {
		d.taking[run] = true
		return false
	}
	if d.taking == nil {
		d.taking = map[uuid.UUID]bool{}
	}
	d.taking[run] = false
	return true
}

func (d *Dispatcher) disown(run uuid.UUID) (asked bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	asked = d.taking[run]
	delete(d.taking, run)
	return asked
}

// takeRefWithin takes the intake of a run with ref until its waiting deadline and answers what the
// last attempt decided. A collection's
// window that moved the deadline (B117) takes it again until the moved one: its holds then wait
// the window out.
func (d *Dispatcher) takeRefWithin(server context.Context, run model.Run) (IntakeOutcome, int, error) {
	var outcome IntakeOutcome
	total := 0
	for {
		ctx, cancel := context.WithDeadline(server, waitingDeadline(run, d.deadline))
		attempts, err := retry(ctx, func() error {
			// A paused server writes nothing (B81): each attempt waits for the leader, fenced.
			fenced, release, err := d.awaitPlanning(ctx, run.ID)
			if err != nil {
				return err
			}
			defer release()
			outcome, err = d.intake.Reconcile(fenced, run)
			return err
		}, intakeAnswered)
		cancel()
		total += attempts
		var maintenance *model.MaintenanceError
		if !errors.As(err, &maintenance) {
			return outcome, total, err
		}
		run.MaintenanceUntil = &maintenance.Until
	}
}

// awaitPlanning waits until the server leads and the run's next planning is due (B143), and
// returns the leadership's fence for that planning. A failed planning is not tried before its time,
// which is looked at with the fence held, since a resume's own attempt may have set a new one; the
// fence is let go before another wait.
func (d *Dispatcher) awaitPlanning(ctx context.Context, run uuid.UUID) (context.Context, context.CancelFunc, error) {
	for {
		if err := sleep(ctx, d.intake.planningWait(run)); err != nil {
			return nil, nil, err
		}
		if err := awaitLeader(ctx, d.leader); err != nil {
			return nil, nil, err
		}
		fenced, release := fence(ctx, d.leader)
		if d.intake.planningWait(run) == 0 {
			return fenced, release, nil
		}
		release()
	}
}

// intakeAnswered is an intake's error that another try right away would not change.
func intakeAnswered(err error) bool {
	return errors.Is(err, ErrPushInFlight) || errors.Is(err, ErrPushKept) || errors.Is(err, ErrAwaitsOrigin) || isMaintenance(err) || finalError(err)
}

// isMaintenance is an intake that a collection's window put off (B117).
func isMaintenance(err error) bool {
	var maintenance *model.MaintenanceError
	return errors.As(err, &maintenance)
}

// armedDeadline is the waiting deadline of a run and the one scheduling that owns it, from its
// arming until its takeover is over: a timer that fired while another scheduling owns the deadline,
// or none does, decides nothing, and nobody but the owner arms the same deadline again. stop stops
// its timer.
type armedDeadline struct {
	at         time.Time
	generation uint64 // the scheduling's
	stop       func() bool
}

// expiry is one armed expiry of a run's deadline due: its attempt-th try, armed by the
// scheduling generation, 0 before it is armed.
type expiry struct {
	due        time.Time
	attempt    int
	generation uint64
}

// arm sets the waiting deadline of a waiting run: its request time plus WaitingDeadline (B66), or
// the end of the collection's window that moved it plus the drain's bound (B117). A deadline is
// armed once; a later one replaces it.
func (d *Dispatcher) arm(ctx context.Context, run model.Run) {
	d.rearm(ctx, run, expiry{})
}

// rearm is arm by the expiry owner, which arms its run's deadline again whatever it is now.
func (d *Dispatcher) rearm(ctx context.Context, run model.Run, owner expiry) {
	due := waitingDeadline(run, d.deadline)
	d.schedule(ctx, run, owner, expiry{due: due, attempt: 1}, max(0, due.Sub(d.now())))
}

// schedule arms the expiry next of run's deadline after wait: the first try at the deadline itself,
// a later one after the backoff of a takeover that failed for a moment. The deadline's owner hands
// it over to next; anybody else, the zero owner, only takes a deadline that nobody owns or that lies
// before next's. Each scheduling is a generation of its own, so the stop handle of an expiry that
// fired at once and armed its retry before this call stored the handle never overwrites the retry's.
func (d *Dispatcher) schedule(ctx context.Context, run model.Run, owner, next expiry, wait time.Duration) {
	d.mutex.Lock()
	armed, found := d.deadlines[run.ID]
	free := !found || next.due.After(armed.at)
	if owner.generation != 0 {
		free = d.ownsLocked(run.ID, owner)
	}
	if !free || d.stopped || d.paused {
		d.mutex.Unlock()
		return
	}
	if found {
		armed.stop()
	}
	d.generations++
	next.generation = d.generations
	d.deadlines[run.ID] = armedDeadline{at: next.due, generation: next.generation, stop: func() bool { return false }} // claimed; the timer replaces it below
	d.mutex.Unlock()
	stop := d.afterFunc(wait, func() { d.goOwned(func() { d.expire(ctx, run, next) }) })
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if claimed, found := d.deadlines[run.ID]; found && claimed.generation == next.generation {
		d.deadlines[run.ID] = armedDeadline{at: next.due, generation: next.generation, stop: stop}
		return
	}
	stop() // disarmed, expired or replaced while it was armed: a fired timer's stop does nothing
}

func (d *Dispatcher) disarm(run uuid.UUID) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if armed, found := d.deadlines[run]; found {
		armed.stop()
		delete(d.deadlines, run)
	}
}

// expire ends a run whose push did not arrive by its deadline (a unit of work of its own): a
// push whose ref landed but was never taken (its client went before the server read it) is taken
// now instead (B66). A deadline that a collection's window moved meanwhile, or moves now, is
// armed again; a run whose deadline a window moved ends errored, not cancelled (B117). A run whose
// takeover failed for a moment is tried again after a backoff (tryAgain); a pushed run is never
// ended "no push received" while its push may have landed (B66, B92). A takeover a pause or the
// server's stop ended decides nothing: the resume and the next start reconcile the run (B81). An
// expiry that no longer owns the deadline does nothing but say so; the fence comes before the question,
// so a loss of the leadership after it, which disarms every deadline, ends the takeover too.
func (d *Dispatcher) expire(server context.Context, run model.Run, current expiry) {
	fenced, release := fence(server, d.leader) // a pause ends it; the resume arms the deadline again
	defer release()
	we := wideevent.Begin(d.emitter, "run.expire")
	defer we.Emit()
	we.UUID("run.id", run.ID)
	if !d.owns(run.ID, current) {
		we.String("run.expire", expiryDisowned).Success()
		return
	}
	// It owns the deadline until its takeover is over, and on while a push in flight decides.
	parked := false
	defer func() {
		if !parked {
			d.disownDeadline(run.ID, current)
		}
	}()
	if current.attempt > 1 {
		we.Int("run.expire_attempt", current.attempt)
	}
	// Bounded, and ended by the server's stop: it may wait on a project's repository.
	ctx, cancel := context.WithTimeout(wideevent.NewContext(fenced, we), d.intake.RecoveryTimeout())
	if d.moved(ctx, &run, current.due) {
		cancel()
		we.String("run.expire", "a collection's window moved its deadline").Success()
		d.rearm(server, run, current)
		return
	}
	decided, err := d.intake.ReconcileWhile(ctx, run, func() bool { return d.owns(run.ID, current) })
	cancel()
	if err != nil {
		we.Err("run.reconcile_error", err)
	}
	switch {
	case decided.Queued():
		we.String("run.expire", "its push had arrived; queued").Success()
	case decided.Ended():
		// The takeover decided the run by ending it (a count out of time, a tree over the
		// bounds): nothing is left to try again (B66).
		we.String("run.expire", "its intake ended the run ("+decided.Run.Summary+")").Success()
	case fenced.Err() != nil:
		we.String("run.expire", "ended by a pause or the server's stop").Success()
	case !d.owns(run.ID, current):
		we.String("run.expire", expiryDisowned).Success()
	case d.deferred(server, we, &run, current, err):
		parked = errors.Is(err, ErrPushInFlight)
	default:
		if takenAgain(err) { // its tries outlasted their bound
			err = fmt.Errorf("%w: %w", errTakeoverExhausted, err)
		}
		d.endExpired(wideevent.NewContext(server, we), run, current, err)
	}
}

// deferred answers whether a takeover that failed with err leaves the run's decision for later:
// to the end of a push in flight (B1), to a collection's window that moved its deadline (B117),
// or to the next try of a takeover that failed for a moment (tryAgain), unless those tries
// outlasted their bound.
func (d *Dispatcher) deferred(server context.Context, we *wideevent.Event, run *model.Run, current expiry, err error) bool {
	var maintenance *model.MaintenanceError
	switch {
	case errors.Is(err, ErrPushInFlight):
		// A push of the run is being taken; it decides. Its end, not a timer, brings the deadline
		// back to the run (B1).
		we.String("run.expire", "a push is in flight; decided when it ends").Success()
		decided := *run
		d.intake.AfterPush(run.ID, func() { d.goOwned(func() { d.expire(server, decided, current) }) })
		return true
	case errors.As(err, &maintenance):
		run.MaintenanceUntil = &maintenance.Until
		we.String("run.expire", "a collection's window moved its deadline").Success()
		d.rearm(server, *run, current)
		return true
	case takenAgain(err):
		return d.tryAgain(server, we, *run, current)
	}
	return false
}

// tryAgain arms the next try of a takeover that failed for a moment (a gate's wait, a read;
// takenAgain): the run is not ended on that (B66, B92). False once the failures outlast
// expiryRetryBound, counted from the deadline or from this server's start, whichever is later
// (a long outage grants a fresh bound): the run ends as not taken. With standbys the hour starts
// with the leading period at the earliest: a standby may have started long before it led.
func (d *Dispatcher) tryAgain(server context.Context, we *wideevent.Event, run model.Run, current expiry) bool {
	if !d.now().Before(d.retriesFrom(current.due).Add(expiryRetryBound)) {
		we.Bool("run.expire_exhausted", true)
		return false
	}
	d.expiryRetries.Inc()
	we.String("run.expire", "its intake failed for a moment; tried again").Success()
	d.schedule(server, run, current, expiry{due: current.due, attempt: current.attempt + 1}, retryBackoff(current.attempt))
	return true
}

// retriesFrom is when the hour of retries of a takeover whose deadline was due began.
func (d *Dispatcher) retriesFrom(due time.Time) time.Time {
	from := due
	if d.createdAt.After(from) {
		from = d.createdAt
	}
	if !d.intake.KeepsPushes() {
		return from
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.ledAt.After(from) {
		from = d.ledAt
	}
	return from
}

// expiryDisowned is what the event of an expiry says that no longer owns its deadline.
const expiryDisowned = "its deadline is over or another expiry's"

// errDeadlineLost is an expiry that no longer owns the deadline it acts on: whoever does decides.
// It is no conflict: the run waits on, with what its push left.
var errDeadlineLost = errors.New("the run's deadline is another expiry's")

// owns says whether current owns run's deadline: not once a later deadline or its own next try
// replaced it, nor once it was disarmed, by a pause or because the run waits no more.
func (d *Dispatcher) owns(run uuid.UUID, current expiry) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.ownsLocked(run, current)
}

func (d *Dispatcher) ownsLocked(run uuid.UUID, current expiry) bool {
	armed, found := d.deadlines[run]
	return found && armed.generation == current.generation
}

// disownDeadline ends current's ownership of run's deadline, if it still has it: its takeover is over.
func (d *Dispatcher) disownDeadline(run uuid.UUID, current expiry) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.ownsLocked(run, current) {
		delete(d.deadlines, run)
	}
}

// moved reads the run again and moves its deadline past a window this server runs in its
// repository (B117); it answers whether its deadline now lies past due, the one that expired. A
// failed read keeps run as it was armed.
func (d *Dispatcher) moved(ctx context.Context, run *model.Run, due time.Time) bool {
	we := wideevent.FromContext(ctx)
	if current, err := d.byID(ctx, run.ID); err != nil {
		we.Err("run.read_error", err)
	} else {
		*run = *current
	}
	if run.State != model.RunStateWaiting {
		return false // the end's guarded write finds it moved on
	}
	if _, err := d.intake.MoveDeadline(ctx, run); err != nil {
		we.Err("run.maintenance_error", err)
	}
	return waitingDeadline(*run, d.deadline).After(due)
}

// expiryRetryBound is how long past its deadline a run's takeover that keeps failing for a moment
// is tried again before the run ends as not taken (B66).
const expiryRetryBound = time.Hour

// errTakeoverExhausted is a takeover at the deadline that failed for a moment on every try within
// expiryRetryBound.
var errTakeoverExhausted = errors.New("the takeover kept failing past its bound")

// takenAgain says whether a run's takeover at its deadline that failed with err is tried again
// rather than the run ended: every failure but a decided one, a push that could not be accepted or
// counted within the recovery's bound (ErrNotAccepted, ErrNoCount), a commit no fetch has brought
// (ErrAwaitsOrigin), a run that moved on
// (model.ErrConflict) or is not there (model.ErrNotFound).
func takenAgain(err error) bool {
	return err != nil && !errors.Is(err, ErrNotAccepted) && !errors.Is(err, ErrNoCount) && !errors.Is(err, ErrAwaitsOrigin) &&
		!errors.Is(err, model.ErrConflict) && !errors.Is(err, model.ErrNotFound)
}

// endExpired ends a run whose deadline passed without its push or its intake taken, err being
// why its last taking failed: errored under maintenance when a collection's window moved its
// deadline and nothing of its own landed (B117), else cancelled with the summary that says what
// it missed (B66, B92).
func (d *Dispatcher) endExpired(ctx context.Context, run model.Run, current expiry, err error) {
	exhausted := errors.Is(err, errTakeoverExhausted)
	landed := run.Pushed && (errors.Is(err, ErrNotAccepted) || errors.Is(err, ErrNoCount) || exhausted)
	switch {
	case landed:
		// its push landed: never "no push received" (B92)
		d.cancelExpired(ctx, run, current, model.SummaryNotAccepted)
	case errors.Is(err, ErrAwaitsOrigin):
		// whatever window moved its deadline: its commit is what it missed (B113)
		d.endAwaitingCommit(ctx, run, current)
	case exhausted || errors.Is(err, ErrNoCount):
		// a run with ref whose intake kept failing, or found no free count: not taken, whatever
		// window once moved its deadline (B66, B92)
		d.cancelExpired(ctx, run, current, model.SummaryNotTaken)
	case run.MaintenanceUntil != nil:
		d.endWaiting(ctx, run, current, model.SummaryMaintenance(*run.MaintenanceUntil), func(attempt context.Context) error {
			_, err := d.runs.ExpireUnderMaintenance(attempt, run.ID, *run.MaintenanceUntil)
			return err
		})
	case !run.Pushed:
		d.cancelExpired(ctx, run, current, model.SummaryNotTaken)
	default:
		d.cancelExpired(ctx, run, current, model.SummaryNoPush)
	}
}

// endAwaitingCommit finishes errored a run whose deadline passed while it waited for its commit,
// with why it never came (B113).
func (d *Dispatcher) endAwaitingCommit(ctx context.Context, run model.Run, current expiry) {
	cause := d.intake.awaited(run.ID)
	d.endWaiting(ctx, run, current, cause.Error(), func(attempt context.Context) error {
		_, err := d.runs.ExpireAwaitingCommit(attempt, run.ID, cause, run.MaintenanceUntil)
		if err == nil {
			d.intake.failures.CountFailure(cause)
		}
		return err
	})
}

// cancelExpired cancels a run whose deadline passed without its push taken, with summary (B66).
func (d *Dispatcher) cancelExpired(ctx context.Context, run model.Run, current expiry, summary string) {
	d.endWaiting(ctx, run, current, summary, func(attempt context.Context) error {
		_, err := d.runs.ExpireWaiting(attempt, run.ID, summary, run.MaintenanceUntil)
		return err
	})
}

// endWaiting ends a waiting run whose deadline passed by end, summary saying why, and drops what
// its push left. The deadline keeps the run until the record holds that end: every attempt has
// a fresh bounded context, tried again with backoff while the server lives (B66). end is guarded
// on the deadline it expired for: a collection's window that moved it meanwhile arms the moved
// one instead (B117).
func (d *Dispatcher) endWaiting(ctx context.Context, run model.Run, current expiry, summary string, end func(attempt context.Context) error) {
	we := wideevent.FromContext(ctx)
	attempts, err := retry(ctx, func() error {
		if err := awaitLeader(ctx, d.leader); err != nil { // a paused server writes nothing (B81)
			return err
		}
		fenced, release := fence(ctx, d.leader)
		defer release()
		if !d.owns(run.ID, current) { // a pause between two attempts gave the deadline away
			return errDeadlineLost
		}
		attempt, cancel := context.WithTimeout(fenced, recordAttemptTimeout)
		defer cancel()
		return end(attempt)
	}, finalError)
	if attempts > 1 {
		we.Int("run.abort_attempts", attempts)
	}
	switch {
	case errors.Is(err, ErrDeadlineMoved):
		we.String("run.expire", "a collection's window moved its deadline").Success()
		// As its owner: a short window moves the recorded end and leaves the deadline as it is, and
		// the change of the move found the deadline taken.
		if moved, readError := d.byID(ctx, run.ID); readError == nil {
			d.rearm(ctx, *moved, current)
		} else {
			d.schedule(ctx, run, current, expiry{due: current.due, attempt: current.attempt + 1}, retryBackoff(current.attempt))
		}
		return
	case errors.Is(err, errDeadlineLost):
		we.String("run.expire", expiryDisowned).Success()
		return
	case errors.Is(err, model.ErrConflict):
		we.String("run.expire", "the run moved on").Success()
		return
	case err != nil:
		we.Failure(err)
		return
	}
	dropping, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	if err := d.intake.Drop(dropping, run); err != nil {
		we.Err("run.drop_error", err).Bool("degraded", true)
	}
	we.String("run.expire", summary).Success()
}

// redispatch reads a run again and acts on its state; a failed read goes to readFailed, whose
// retry round brings the run back, so a run whose offer it carries is not stranded by one failed
// read and nothing waits on a retry loop of its own.
func (d *Dispatcher) redispatch(ctx context.Context, id uuid.UUID) {
	current, err := d.byID(ctx, id)
	if err != nil {
		wideevent.FromContext(ctx).Err("run.redispatch_error", err)
		d.readFailed(ctx, err, false, id)
		return
	}
	d.dispatch(ctx, *current)
}

// Holds implements AgentHoldings by the agents' dispatch; with M1's executor no agent holds
// anything.
func (d *Dispatcher) Holds(agent, project uuid.UUID) bool {
	holdings, onAgents := d.agents.(AgentHoldings)
	return onAgents && holdings.Holds(agent, project)
}

// Unproven implements AgentHoldings as Holds does.
func (d *Dispatcher) Unproven(agent, project uuid.UUID) bool {
	holdings, onAgents := d.agents.(AgentHoldings)
	return onAgents && holdings.Unproven(agent, project)
}

// Assigned implements AgentAssignments as Holds does AgentHoldings.
func (d *Dispatcher) Assigned(agent, assignment uuid.UUID) (AssignedRun, bool) {
	assignments, onAgents := d.agents.(AgentAssignments)
	if !onAgents {
		return AssignedRun{}, false
	}
	return assignments.Assigned(agent, assignment)
}
