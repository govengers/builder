package service

import (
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
	// lookupDeadline bounds one lookup of an answer from the record (B74).
	lookupDeadline time.Duration
	now            func() time.Time
	afterFunc      func(delay time.Duration, work func()) (stop func() bool)
	scheduler      *Scheduler
	observers      []RunObserver

	mutex     sync.Mutex
	deadlines map[uuid.UUID]armedDeadline
	pending   map[uuid.UUID]bool
	// lookups are the queued runs whose answer from the record (B74) is looked up, lookupOrder the
	// same in queued order, lookingUp how many lookups run; offered are the runs that the record
	// did not answer and that went to the Scheduler.
	lookups     map[uuid.UUID]*lookup
	lookupOrder []*lookup
	lookingUp   int
	offered     map[uuid.UUID]bool
	// toOffer are the runs released for their offer, in order; offering says one caller drains it.
	toOffer  []model.Run
	offering bool
	// deadlineHandled, for tests, is called after a lookup's deadline was handled.
	deadlineHandled func(run uuid.UUID)
	resync          bool
	wake            chan struct{}
	// starts carries the runs the Scheduler gave a slot to Run, which executes them on its
	// context; closed ends a send after Run stopped.
	starts  chan uuid.UUID
	closed  chan struct{}
	closing sync.Once
	work    sync.WaitGroup
	stopped bool
	// stuck are leftover sandboxes whose removal failed, each holding a slot; unknownLeftovers is
	// a runtime that could not list them, which holds every slot.
	stuck            map[uuid.UUID]uuid.UUID // leftover run -> the holder of its slot
	unknownLeftovers bool
	// paused is a server that lost its database (B81): it starts nothing and arms no deadline;
	// resumes carries each Resume to the goroutine that handles the changes.
	paused  bool
	resumes chan resumption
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
}

// DispatcherOptions are the dependencies of a Dispatcher. Every service, Sandboxes, Logs,
// ChangeFeed and Emitter are required; Slots and WaitingDeadline are positive; Now and AfterFunc
// replace the clock in tests.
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
	// Leadership, when set, leads the dispatcher (B81): it starts paused, its first Resume is the
	// start's reconciliation, and its writes are fenced by the leadership. Without one, Run
	// reconciles at its start and nothing pauses.
	Leadership Leadership
}

// NewDispatcher checks the options and builds its Scheduler.
func NewDispatcher(options *DispatcherOptions) (*Dispatcher, error) {
	if options == nil || options.RunService == nil || options.IntakeService == nil || options.ExecutionService == nil || options.AnswerService == nil || options.Sandboxes == nil ||
		options.Logs == nil || options.ChangeFeed == nil || options.Emitter == nil || options.WaitingDeadline <= 0 || options.Registerer == nil {
		return nil, errors.New("dispatcher: the services, Sandboxes, Logs, ChangeFeed, Emitter, Registerer and a positive WaitingDeadline are required")
	}
	dispatcher := &Dispatcher{
		runs: options.RunService, intake: options.IntakeService, executions: options.ExecutionService, answers: options.AnswerService,
		sandboxes: options.Sandboxes,
		logs:      options.Logs, feed: options.ChangeFeed, emitter: options.Emitter, deadline: options.WaitingDeadline,
		now: options.Now, afterFunc: options.AfterFunc, observers: slices.Clone(options.Observers),
		deadlines: map[uuid.UUID]armedDeadline{}, pending: map[uuid.UUID]bool{}, lookups: map[uuid.UUID]*lookup{}, offered: map[uuid.UUID]bool{}, wake: make(chan struct{}, 1),
		starts: make(chan uuid.UUID), closed: make(chan struct{}), stuck: map[uuid.UUID]uuid.UUID{}, resumes: make(chan resumption), reconciled: make(chan struct{}), ended: make(chan struct{}),
		unread: map[uuid.UUID]bool{}, maximumUnread: maximumUnread, unreadable: map[uuid.UUID]error{},
		readFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.Namespace, Subsystem: "runs", Name: "dispatch_read_failures_total",
			Help: "Reads of the record by the dispatcher that failed for good; their runs wait for the next resynchronisation.",
		}),
	}
	if dispatcher.now == nil {
		dispatcher.now = time.Now
	}
	dispatcher.leader, dispatcher.led = options.Leadership, options.Leadership != nil
	dispatcher.paused = dispatcher.led
	dispatcher.lookupDeadline = options.LookupDeadline
	if dispatcher.lookupDeadline <= 0 {
		dispatcher.lookupDeadline = defaultLookupDeadline
	}
	if dispatcher.afterFunc == nil {
		dispatcher.afterFunc = func(delay time.Duration, work func()) func() bool { return time.AfterFunc(delay, work).Stop }
	}
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: options.Slots, Start: dispatcher.startExecution, Changed: options.SlotsChanged})
	if err != nil {
		return nil, err
	}
	dispatcher.scheduler = scheduler
	scheduler.Pause(dispatcher.led)
	if err := registerSchedulerGauges(options.Registerer, options.Namespace, scheduler); err != nil {
		return nil, err
	}
	if err := options.Registerer.Register(dispatcher.readFailures); err != nil {
		return nil, fmt.Errorf("dispatcher: register metrics: %w", err)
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
		if err := d.establish(ctx, ctx); err != nil {
			if parent.Err() != nil {
				return nil // the server stopped while it reconciled; the next start reconciles again
			}
			return err
		}
	}
	d.intake.OnCountWaiting(func(run uuid.UUID) { d.countLater(ctx, run) })
	defer d.intake.OnCountWaiting(nil)
	handling, stopHandling := context.WithCancel(ctx)
	handled, executed := make(chan struct{}), make(chan struct{})
	d.goOwned(func() {
		defer close(handled)
		d.handleChanges(handling)
	})
	d.goOwned(func() {
		defer close(executed)
		d.executeStarts(handling)
	})
	err := d.feed.Run(ctx, d.onChange, d.onResync)
	stopHandling()
	<-handled
	<-executed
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
	d.closeStarts()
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
	failures := d.reconcileSandboxes(ctx, server)
	running, err := d.runs.InStates(ctx, model.RunStateRunning)
	if err != nil {
		we.Failure(err)
		return err
	}
	failures = append(failures, d.reconcileRunning(ctx, server, running)...)
	queued, err := d.runs.InStates(ctx, model.RunStateQueued)
	if err != nil {
		we.Failure(err)
		return err
	}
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

// reconcileSandboxes removes every leftover sandbox and workspace; a leftover the runtime does
// not remove holds a slot (holdLeftover), a runtime that cannot be asked holds them all.
func (d *Dispatcher) reconcileSandboxes(ctx, server context.Context) []error {
	var failures []error
	leftovers, err := d.sandboxes.Leftovers(ctx)
	if err != nil {
		failures = append(failures, err)
		d.retryLeftovers(server, 1)
	}
	stuck := 0
	for _, leftover := range leftovers {
		if err := d.sandboxes.RemoveLeftover(ctx, leftover); err != nil {
			failures = append(failures, err)
			stuck++
			d.holdLeftover(server, leftover, 1)
		}
	}
	workspaces, err := filepath.Glob(filepath.Join(d.logs.Root(), "*", "workspace"))
	failures = append(failures, err)
	for _, workspace := range workspaces {
		failures = append(failures, removeTree(workspace))
	}
	wideevent.FromContext(ctx).Int("reconcile.leftover_sandboxes", len(leftovers)).Int("reconcile.leftovers_stuck", stuck).
		Int("reconcile.workspaces", len(workspaces))
	return failures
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
		if err := d.finishRecovered(ctx, server, run.ID, recovered); err != nil {
			failures = append(failures, err)
		}
	}
	wideevent.FromContext(ctx).Int("reconcile.running_with_verdict", kept)
	return failures
}

// finishRecovered writes a recovered verdict to the record in one bounded attempt and removes its
// file; a failed write leaves the file and is retried while the server lives (finishLater).
func (d *Dispatcher) finishRecovered(ctx, server context.Context, run uuid.UUID, recovered keptOutcome) error {
	attempt, cancel := context.WithTimeout(ctx, recordAttemptTimeout)
	defer cancel()
	_, err := d.runs.Finish(attempt, run, recovered.Outcome, recovered.stages())
	switch {
	case errors.Is(err, model.ErrConflict):
		// The run ended meanwhile; cancelled, it takes the kept stages beside its cancel (B8).
		return d.executions.settleKeptStages(ctx, run, recovered)
	case err != nil:
		// The file a stopped server left may never have been synced: it carries the verdict
		// while the write is retried (B66).
		d.executions.keepOutcome(ctx, d.logs.Directory(run), err)
		d.goOwned(func() { d.finishLater(server, run, recovered) })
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
		if err := d.finishRecovered(ctx, server, run.ID, recovered); err != nil {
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
	queued := 0
	for _, run := range waiting {
		if !run.Pushed {
			d.dispatch(server, run) // its deadline and its intake outlive the attempt
			continue
		}
		taken, err := d.intake.Reconcile(ctx, run)
		switch {
		case taken:
			queued++
		case err == nil, errors.Is(err, ErrPushInFlight):
			d.arm(server, run)
		default:
			failures = append(failures, err)
		}
	}
	wideevent.FromContext(ctx).Int("reconcile.waiting_queued", queued)
	return failures
}

// finishLater writes a recovered verdict to the record with backoff while the server lives, and
// removes its file once the record holds it (B66).
func (d *Dispatcher) finishLater(ctx context.Context, run uuid.UUID, recovered keptOutcome) {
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
		_, err := d.runs.Finish(attempt, run, recovered.Outcome, recovered.stages())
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
	d.logs.End(run)
	we.Success()
}

// leftoverRetryCap bounds the wait between two attempts to remove a leftover sandbox.
const leftoverRetryCap = 5 * time.Minute

// holdLeftover keeps one slot taken for a leftover sandbox the runtime did not remove and tries
// again after a backoff, a deadline timer each time, on exactly the ids it found; the slot is
// freed once it is gone, so the runs executing and the sandboxes alive never exceed the slots
// (B71), and a queued run of that id waits for it. Readiness reports it.
func (d *Dispatcher) holdLeftover(ctx context.Context, leftover model.Leftover, attempt int) {
	run := leftover.Run
	d.mutex.Lock()
	holder, held := d.stuck[run]
	if !held {
		// A slot of its own, not the run's: a queued run of that id is still offered.
		holder = uuid.New()
		d.stuck[run] = holder
	}
	d.mutex.Unlock()
	if !held {
		d.scheduler.Reserve(holder)
		// A queued run of that id that waits for a slot must not get one before its leftover is
		// gone (it is offered again then).
		d.scheduler.Withdraw(run)
	}
	d.afterFunc(backoff(attempt), func() {
		d.goOwned(func() {
			we := wideevent.Begin(d.emitter, "startup.leftover")
			defer we.Emit()
			we.UUID("run.id", run).Int("leftover.attempt", attempt+1)
			if err := d.sandboxes.RemoveLeftover(wideevent.NewContext(ctx, we), leftover); err != nil {
				we.Err("leftover.error", err).Bool("degraded", true).Success()
				d.holdLeftover(ctx, leftover, attempt+1)
				return
			}
			d.mutex.Lock()
			delete(d.stuck, run)
			d.mutex.Unlock()
			d.scheduler.Done(holder)
			// A queued run of that id waited for its leftover to go; now it may run.
			d.redispatch(wideevent.NewContext(ctx, we), run)
			we.Success()
		})
	})
}

// retryLeftovers asks the runtime for the leftovers again after a backoff while it could not
// answer; meanwhile every slot stays taken.
func (d *Dispatcher) retryLeftovers(ctx context.Context, attempt int) {
	d.mutex.Lock()
	d.unknownLeftovers = true
	d.mutex.Unlock()
	d.scheduler.Block(true)
	d.afterFunc(backoff(attempt), func() {
		d.goOwned(func() {
			we := wideevent.Begin(d.emitter, "startup.leftovers")
			defer we.Emit()
			leftovers, err := d.sandboxes.Leftovers(wideevent.NewContext(ctx, we))
			if err != nil {
				we.Err("leftover.error", err).Bool("degraded", true).Success()
				d.retryLeftovers(ctx, attempt+1)
				return
			}
			for _, leftover := range leftovers {
				if err := d.sandboxes.RemoveLeftover(ctx, leftover); err != nil {
					d.holdLeftover(ctx, leftover, 1)
				}
			}
			d.mutex.Lock()
			d.unknownLeftovers = false
			d.mutex.Unlock()
			d.scheduler.Block(false)
			we.Int("reconcile.leftover_sandboxes", len(leftovers)).Success()
		})
	})
}

// backoff is the wait before attempt (1, 2, ...): exponential with jitter, capped.
func backoff(attempt int) time.Duration {
	wait := min(retryFirst<<min(attempt-1, 8), leftoverRetryCap)
	return wait + rand.N(wait/5+1) //nolint:gosec // G404: jitter needs no cryptographic randomness
}

// Slots answers the slots in use, by runs and by leftovers the runtime keeps, and their total.
func (d *Dispatcher) Slots() (inUse, total int) {
	executing, _ := d.scheduler.Counts()
	return executing, d.scheduler.Slots()
}

// Ready says whether the dispatcher runs with all of its slots: not while a leftover sandbox
// the runtime did not remove holds one, or while the runtime cannot be asked for them
// (readiness, design B66).
func (d *Dispatcher) Ready(context.Context) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	switch {
	case d.unknownLeftovers:
		return errors.New("the runtime cannot be asked for leftover sandboxes; no run starts")
	case len(d.stuck) > 0:
		return fmt.Errorf("%d leftover sandboxes could not be removed; each holds a slot", len(d.stuck))
	case d.unreadableList != nil:
		return fmt.Errorf("the read of the open runs failed for good; they wait for the next resynchronisation: %w", d.unreadableList)
	}
	if err := unreadableReport(d.unreadable); err != nil {
		return fmt.Errorf("a read of the record failed for good; its runs wait for their next change or resynchronisation: %w", err)
	}
	if err := d.executions.unreadableError(); err != nil {
		return fmt.Errorf("an execution's read of the record failed for good; its run stays queued: %w", err)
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
	d.scheduler.Pause(true)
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
	d.mutex.Unlock()
	we.Bool("reconcile.first", first)
	var err error
	if first {
		err = d.reconcile(ctx, server)
	} else {
		err = d.reconcileAfterPause(wideevent.NewContext(ctx, we), server)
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
	d.scheduler.Pause(false)
	d.startLookups(server)
	if !first {
		// A resume reads the open runs again; at the start the feed's first resynchronisation does.
		d.onResync()
	}
	we.Success()
	return nil
}

// reconcileAfterPause is reconcile without the sandboxes' removal and without the runs this
// server executes: they ran on through the pause.
func (d *Dispatcher) reconcileAfterPause(ctx, server context.Context) error {
	we := wideevent.FromContext(ctx)
	executing := d.executions.Executing()
	elsewhere := func(runs []model.Run) []model.Run {
		return slices.DeleteFunc(runs, func(run model.Run) bool { return slices.Contains(executing, run.ID) })
	}
	running, err := d.runs.InStates(ctx, model.RunStateRunning)
	if err != nil {
		return err
	}
	running = elsewhere(running)
	failures := d.reconcileRunning(ctx, server, running)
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
		pending, resync := d.pending, d.resync
		d.pending, d.resync = map[uuid.UUID]bool{}, false
		d.mutex.Unlock()
		if resync {
			d.resynchronise(ctx)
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

// resynchronise reads every waiting and queued run again, and every run this server executes
// or whose log someone follows, so an end missed while the feed reconnected still stops an
// execution and ends the log's followers (a unit of work of its own).
func (d *Dispatcher) resynchronise(ctx context.Context) {
	for _, observer := range d.observers {
		observer.Resync(ctx) // each a unit of work of its own, whatever the reads below find
	}
	// The feed is back, so is the record: stages it refused while down go now (B8).
	d.settleStages(ctx)
	we := wideevent.Begin(d.emitter, "run.resync")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	// A failed read is tried again with the next retry round (readFailed), never in place: change
	// handling goes on meanwhile. Each page is bounded, not the whole list: a long backlog on a
	// slow database still completes.
	open, err := d.runs.InStatesEachPageWithin(ctx, recordAttemptTimeout, model.RunStateWaiting, model.RunStateQueued)
	if err != nil {
		we.Failure(err)
		d.readFailed(ctx, err, true)
		return
	}
	// The open runs were read: the list is answered, and every run read here is dispatched below,
	// which ends its report. A watched run whose read fails for good below reports it again.
	d.mutex.Lock()
	d.unreadableList = nil
	d.mutex.Unlock()
	slices.SortFunc(open, func(left, right model.Run) int { return queuedAt(left).Compare(queuedAt(right)) })
	for _, run := range open {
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
	if answered {
		d.readsAnswered()
	}
	we.Int("runs.open", len(open)).Int("runs.watched", len(watched)).Success()
}

// watched are the runs a resynchronisation reads one by one besides the open ones: those this
// server executes, those whose log someone follows, and those whose read failed for good (the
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
	for _, ids := range [][]uuid.UUID{d.executions.Executing(), d.logs.Followed(), failed, d.executions.unreadableRuns()} {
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
	run, err := d.byID(ctx, id)
	if err != nil {
		we.Failure(err)
		d.readFailed(ctx, err, false, id)
		return model.Run{}, err
	}
	we.String("run.state", string(run.State)).Success()
	return *run, nil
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
	switch run.State {
	case model.RunStateWaiting:
		d.arm(ctx, run)
		if !run.Pushed {
			d.takeRef(ctx, run)
		}
	case model.RunStateQueued:
		d.disarm(run.ID)
		if d.leftBehind(run.ID) {
			// Its old sandbox is still being removed: a new one would share its labels and name.
			return
		}
		d.executions.forgetUnreadable(run.ID) // offered again: an execution reads it anew
		d.offer(ctx, run)
	case model.RunStateFinished, model.RunStateCancelled:
		d.disarm(run.ID)
		d.forget(run.ID)
		d.scheduler.Withdraw(run.ID)
		d.executions.Cancel(run.ID, run.State) // drops a failed read of it too
		d.logs.End(run.ID)
		// The record took a run's end: stages it refused earlier go now (B8).
		d.settleStages(ctx)
	case model.RunStateRunning:
	}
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
	ended    bool // the run ended meanwhile: it is not offered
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
		d.toOffer = append(d.toOffer, run)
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
	position, _ := slices.BinarySearchFunc(d.lookupOrder, added, compareLookups)
	d.lookupOrder = slices.Insert(d.lookupOrder, position, added)
	d.releaseLookups()
	d.mutex.Unlock()
	d.drainOffers()
	d.startLookups(ctx)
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
	deadline := time.AfterFunc(d.lookupDeadline, func() { d.goOwned(func() { d.giveUp(current) }) })
	defer func() {
		deadline.Stop()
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
		delete(d.lookups, head.run.ID)
		if !head.answered && !head.ended {
			d.offered[head.run.ID] = true
			d.toOffer = append(d.toOffer, head.run)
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
		d.scheduler.Offer(next.ID, queuedAt(next))
	}
}

// forget drops what offer noted about an ended run; a lookup still under way is not offered.
func (d *Dispatcher) forget(run uuid.UUID) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	delete(d.offered, run)
	if pending, found := d.lookups[run]; found {
		pending.ended = true
	}
}

// countLater takes the intake of a landed push whose count found no free count (B92) once its push
// let go of the run: as a run with ref's, until the run's deadline.
func (d *Dispatcher) countLater(ctx context.Context, id uuid.UUID) {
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
func (d *Dispatcher) takeRef(server context.Context, run model.Run) {
	d.goOwned(func() {
		we := wideevent.Begin(d.emitter, "run.intake")
		defer we.Emit()
		we.UUID("run.id", run.ID)
		attempts, err := d.takeRefWithin(wideevent.NewContext(server, we), run)
		if attempts > 1 {
			we.Int("run.intake_attempts", attempts)
		}
		switch {
		case errors.Is(err, ErrPushInFlight):
			we.String("run.intake", "under way").Success()
		case errors.Is(err, model.ErrConflict):
			we.String("run.intake", "the run moved on").Success()
		case err != nil:
			we.Failure(err)
		default:
			we.String("run.intake", "decided").Success()
		}
	})
}

// takeRefWithin takes the intake of a run with ref until its waiting deadline. A collection's
// window that moved the deadline (B117) takes it again until the moved one: its holds then wait
// the window out.
func (d *Dispatcher) takeRefWithin(server context.Context, run model.Run) (int, error) {
	total := 0
	for {
		ctx, cancel := context.WithDeadline(server, waitingDeadline(run, d.deadline))
		attempts, err := retry(ctx, func() error {
			// A paused server writes nothing (B81): each attempt waits for the leader, fenced.
			if err := awaitLeader(ctx, d.leader); err != nil {
				return err
			}
			fenced, release := fence(ctx, d.leader)
			defer release()
			_, err := d.intake.Reconcile(fenced, run)
			return err
		}, func(err error) bool { return errors.Is(err, ErrPushInFlight) || isMaintenance(err) || finalError(err) })
		cancel()
		total += attempts
		var maintenance *model.MaintenanceError
		if !errors.As(err, &maintenance) {
			return total, err
		}
		run.MaintenanceUntil = &maintenance.Until
	}
}

// isMaintenance is an intake that a collection's window put off (B117).
func isMaintenance(err error) bool {
	var maintenance *model.MaintenanceError
	return errors.As(err, &maintenance)
}

// armedDeadline is the waiting deadline of a run, armed at at; stop disarms it.
type armedDeadline struct {
	at   time.Time
	stop func() bool
}

// arm sets the waiting deadline of a waiting run: its request time plus WaitingDeadline (B66), or
// the end of the collection's window that moved it plus the drain's bound (B117). A deadline is
// armed once; a later one replaces it.
func (d *Dispatcher) arm(ctx context.Context, run model.Run) {
	due := waitingDeadline(run, d.deadline)
	d.mutex.Lock()
	armed, found := d.deadlines[run.ID]
	if (found && !due.After(armed.at)) || d.stopped || d.paused {
		d.mutex.Unlock()
		return
	}
	if found {
		armed.stop()
	}
	d.deadlines[run.ID] = armedDeadline{at: due, stop: func() bool { return false }} // claimed; the timer replaces it below
	d.mutex.Unlock()
	stop := d.afterFunc(max(0, due.Sub(d.now())), func() { d.goOwned(func() { d.expire(ctx, run, due) }) })
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if claimed, found := d.deadlines[run.ID]; found && claimed.at.Equal(due) {
		d.deadlines[run.ID] = armedDeadline{at: due, stop: stop}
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

// expire ends a run whose push did not arrive by its deadline due (a unit of work of its own): a
// push whose ref landed but was never taken (its client went before the server read it) is taken
// now instead (B66). A deadline that a collection's window moved meanwhile, or moves now, is
// armed again; a run whose deadline a window moved ends errored, not cancelled (B117).
func (d *Dispatcher) expire(server context.Context, run model.Run, due time.Time) {
	d.mutex.Lock()
	if armed, found := d.deadlines[run.ID]; found && armed.at.Equal(due) {
		delete(d.deadlines, run.ID)
	}
	d.mutex.Unlock()
	we := wideevent.Begin(d.emitter, "run.expire")
	defer we.Emit()
	we.UUID("run.id", run.ID)
	// Bounded, and ended by the server's stop: it may wait on a project's repository.
	fenced, release := fence(wideevent.NewContext(server, we), d.leader) // a pause ends it; the resume arms the deadline again
	defer release()
	ctx, cancel := context.WithTimeout(fenced, d.intake.RecoveryTimeout())
	if d.moved(ctx, &run, due) {
		cancel()
		we.String("run.expire", "a collection's window moved its deadline").Success()
		d.arm(server, run)
		return
	}
	taken, err := d.intake.Reconcile(ctx, run)
	cancel()
	if errors.Is(err, ErrPushInFlight) {
		// A push of the run is being taken; it decides. Its end, not a timer, brings the deadline
		// back to the run (B1).
		we.String("run.expire", "a push is in flight; decided when it ends").Success()
		d.intake.AfterPush(run.ID, func() { d.goOwned(func() { d.expire(server, run, due) }) })
		return
	}
	var maintenance *model.MaintenanceError
	if errors.As(err, &maintenance) {
		run.MaintenanceUntil = &maintenance.Until
		we.String("run.expire", "a collection's window moved its deadline").Success()
		d.arm(server, run)
		return
	}
	if err != nil {
		we.Err("run.reconcile_error", err)
	}
	if taken {
		we.String("run.expire", "its push had arrived; queued").Success()
		return
	}
	d.endExpired(wideevent.NewContext(server, we), run, err)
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

// endExpired ends a run whose deadline passed without its push or its intake taken, err being
// why its last taking failed: errored under maintenance when a collection's window moved its
// deadline and nothing of its own landed (B117), else cancelled with the summary that says what
// it missed (B66, B92).
func (d *Dispatcher) endExpired(ctx context.Context, run model.Run, err error) {
	landed := run.Pushed && (errors.Is(err, ErrNotAccepted) || errors.Is(err, ErrNoCount))
	switch {
	case landed:
		// its push landed: never "no push received" (B92)
		d.cancelExpired(ctx, run, model.SummaryNotAccepted)
	case run.MaintenanceUntil != nil:
		d.endWaiting(ctx, run, model.SummaryMaintenance(*run.MaintenanceUntil), func(attempt context.Context) error {
			_, err := d.runs.ExpireUnderMaintenance(attempt, run.ID)
			return err
		})
	case !run.Pushed:
		d.cancelExpired(ctx, run, model.SummaryNotTaken)
	default:
		d.cancelExpired(ctx, run, model.SummaryNoPush)
	}
}

// cancelExpired cancels a run whose deadline passed without its push taken, with summary (B66).
func (d *Dispatcher) cancelExpired(ctx context.Context, run model.Run, summary string) {
	d.endWaiting(ctx, run, summary, func(attempt context.Context) error {
		_, err := d.runs.AbortWaiting(attempt, run.ID, summary)
		return err
	})
}

// endWaiting ends a waiting run whose deadline passed by end, summary saying why, and drops what
// its push left. The deadline keeps the run until the record holds that end: every attempt has
// a fresh bounded context, tried again with backoff while the server lives (B66).
func (d *Dispatcher) endWaiting(ctx context.Context, run model.Run, summary string, end func(attempt context.Context) error) {
	we := wideevent.FromContext(ctx)
	attempts, err := retry(ctx, func() error {
		if err := awaitLeader(ctx, d.leader); err != nil { // a paused server writes nothing (B81)
			return err
		}
		fenced, release := fence(ctx, d.leader)
		defer release()
		attempt, cancel := context.WithTimeout(fenced, recordAttemptTimeout)
		defer cancel()
		return end(attempt)
	}, finalError)
	if attempts > 1 {
		we.Int("run.abort_attempts", attempts)
	}
	switch {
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

// startExecution is the Scheduler's Start: it hands the run to executeStarts, which runs it on
// Run's context; after Run stopped it drops it (the run stays queued for the next start).
func (d *Dispatcher) startExecution(run uuid.UUID) {
	select {
	case d.starts <- run:
	case <-d.closed:
	}
}

// turnAway frees the slot of a run turned away for its held leftover, then reads the held state
// again: a removal that ended meanwhile offered the run while its slot was still taken, which the
// Scheduler ignored, so the offer is made again here.
func (d *Dispatcher) turnAway(ctx context.Context, run uuid.UUID) {
	d.scheduler.Done(run)
	if !d.leftBehind(run) {
		d.redispatch(ctx, run)
	}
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

// leftBehind says whether a leftover sandbox of the run is still being removed.
func (d *Dispatcher) leftBehind(run uuid.UUID) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	_, held := d.stuck[run]
	return held
}

// closeStarts ends every send of a start, once.
func (d *Dispatcher) closeStarts() {
	d.closing.Do(func() { close(d.closed) })
}

// executeStarts executes every run the Scheduler started, each on a goroutine of its own that
// frees its slot when done, until ctx ends.
func (d *Dispatcher) executeStarts(ctx context.Context) {
	// No start is taken any more: a run the Scheduler offers from now on stays queued for the next
	// server, and its sender does not wait for a receiver that is gone (CON-005).
	defer d.closeStarts()
	for {
		select {
		case <-ctx.Done():
			return
		case run := <-d.starts:
			if d.leftBehind(run) {
				// Its old sandbox is still being removed; the removal offers it again. The slot is
				// freed on a goroutine of its own (freeing it may hand a start back to this loop),
				// and then the held state is read again: a removal that ended meanwhile offered the
				// run while its slot was still taken, so the offer is made again here.
				d.goOwned(func() { d.turnAway(ctx, run) })
				continue
			}
			d.goOwned(func() {
				defer d.scheduler.Done(run)
				d.executions.Execute(ctx, run)
			})
		}
	}
}
