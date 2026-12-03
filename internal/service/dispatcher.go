package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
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
	sandboxes  Sandboxes
	logs       *runlog.Logs
	feed       livewire.ChangeFeed
	emitter    wideevent.Emitter
	deadline   time.Duration
	now        func() time.Time
	afterFunc  func(delay time.Duration, work func()) (stop func() bool)
	scheduler  *Scheduler

	mutex     sync.Mutex
	deadlines map[uuid.UUID]func() bool
	pending   map[uuid.UUID]bool
	resync    bool
	wake      chan struct{}
	ctx       context.Context //nolint:containedctx // the context of Run, which the executions and deadlines it starts belong to
	work      sync.WaitGroup
	stopped   bool
}

// DispatcherOptions are the dependencies of a Dispatcher. Every service, Sandboxes, Logs,
// ChangeFeed and Emitter are required; Slots and WaitingDeadline are positive; Now and AfterFunc
// replace the clock in tests.
type DispatcherOptions struct {
	RunService       *RunService
	IntakeService    *IntakeService
	ExecutionService *ExecutionService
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
}

// NewDispatcher checks the options and builds its Scheduler.
func NewDispatcher(options *DispatcherOptions) (*Dispatcher, error) {
	if options == nil || options.RunService == nil || options.IntakeService == nil || options.ExecutionService == nil || options.Sandboxes == nil ||
		options.Logs == nil || options.ChangeFeed == nil || options.Emitter == nil || options.WaitingDeadline <= 0 || options.Registerer == nil {
		return nil, errors.New("dispatcher: the services, Sandboxes, Logs, ChangeFeed, Emitter, Registerer and a positive WaitingDeadline are required")
	}
	dispatcher := &Dispatcher{
		runs: options.RunService, intake: options.IntakeService, executions: options.ExecutionService, sandboxes: options.Sandboxes,
		logs: options.Logs, feed: options.ChangeFeed, emitter: options.Emitter, deadline: options.WaitingDeadline,
		now: options.Now, afterFunc: options.AfterFunc,
		deadlines: map[uuid.UUID]func() bool{}, pending: map[uuid.UUID]bool{}, wake: make(chan struct{}, 1),
	}
	if dispatcher.now == nil {
		dispatcher.now = time.Now
	}
	if dispatcher.afterFunc == nil {
		dispatcher.afterFunc = func(delay time.Duration, work func()) func() bool { return time.AfterFunc(delay, work).Stop }
	}
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: options.Slots, Start: dispatcher.startExecution})
	if err != nil {
		return nil, err
	}
	dispatcher.scheduler = scheduler
	if err := registerSchedulerGauges(options.Registerer, options.Namespace, scheduler); err != nil {
		return nil, err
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
	for _, collector := range []prometheus.Collector{executing, waiting} {
		if err := registerer.Register(collector); err != nil {
			return fmt.Errorf("dispatcher: register metrics: %w", err)
		}
	}
	return nil
}

// Run reconciles, then follows the change feed until ctx ends; it waits for the executions it
// started, which end with ctx, before it returns. Run it once.
func (d *Dispatcher) Run(ctx context.Context) error {
	d.mutex.Lock()
	d.ctx = ctx
	d.mutex.Unlock()
	defer d.stop()
	if err := d.reconcile(ctx); err != nil {
		return err
	}
	handling, stopHandling := context.WithCancel(ctx)
	handled := make(chan struct{})
	d.goOwned(func() {
		defer close(handled)
		d.handleChanges(handling)
	})
	err := d.feed.Run(ctx, d.onChange, d.onResync)
	stopHandling()
	<-handled
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
	}
	return err
}

// stop disarms every deadline, takes no new work and waits for the work the Dispatcher
// started.
func (d *Dispatcher) stop() {
	d.mutex.Lock()
	d.stopped = true
	for run, stop := range d.deadlines {
		stop()
		delete(d.deadlines, run)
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

// reconcile settles what a previous server left (B66): a running run is finished errored after
// its sandbox is removed, a waiting run whose push arrived is queued, every other waiting run
// gets its deadline back. Queued runs reach the Scheduler with the feed's first resync.
func (d *Dispatcher) reconcile(ctx context.Context) error {
	we := wideevent.Begin(d.emitter, "startup.reconcile")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	running, err := d.runs.InStates(ctx, model.RunStateRunning)
	if err != nil {
		we.Failure(err)
		return err
	}
	var failures []error
	for _, run := range running {
		if err := d.sandboxes.Remove(ctx, run.ID); err != nil {
			failures = append(failures, err)
		}
		if err := os.RemoveAll(filepath.Join(d.logs.Directory(run.ID), "workspace")); err != nil {
			failures = append(failures, err)
		}
		if _, err := d.runs.Finish(ctx, run.ID, model.Errored(model.SummaryServerRestarted)); err != nil && !errors.Is(err, model.ErrConflict) {
			failures = append(failures, err)
		}
	}
	waiting, err := d.runs.InStates(ctx, model.RunStateWaiting)
	if err != nil {
		we.Failure(err)
		return err
	}
	queued := 0
	for _, run := range waiting {
		taken, err := d.intake.Reconcile(ctx, run)
		if err != nil {
			failures = append(failures, err)
		}
		if taken {
			queued++
		} else {
			d.arm(run)
		}
	}
	we.Int("reconcile.running_errored", len(running)).Int("reconcile.waiting", len(waiting)).Int("reconcile.waiting_queued", queued)
	if err := errors.Join(failures...); err != nil {
		we.Err("reconcile.error", err).Int("reconcile.failures", len(failures)).Bool("degraded", true)
	}
	we.Success()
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
		case <-d.wake:
		}
		d.mutex.Lock()
		pending, resync := d.pending, d.resync
		d.pending, d.resync = map[uuid.UUID]bool{}, false
		d.mutex.Unlock()
		if resync {
			d.resynchronise(ctx)
		}
		for run := range pending {
			d.handle(ctx, run)
		}
	}
}

// resynchronise reads every waiting and queued run again (a unit of work of its own).
func (d *Dispatcher) resynchronise(ctx context.Context) {
	we := wideevent.Begin(d.emitter, "run.resync")
	defer we.Emit()
	open, err := d.runs.InStates(wideevent.NewContext(ctx, we), model.RunStateWaiting, model.RunStateQueued)
	if err != nil {
		we.Failure(err)
		return
	}
	for _, run := range open {
		d.dispatch(run)
	}
	we.Int("runs.open", len(open)).Success()
}

// handle reads one changed run and acts on its state (a unit of work of its own).
func (d *Dispatcher) handle(ctx context.Context, id uuid.UUID) {
	we := wideevent.Begin(d.emitter, "run.change")
	defer we.Emit()
	we.UUID("run.id", id)
	run, err := d.runs.ByID(wideevent.NewContext(ctx, we), id)
	if err != nil {
		we.Failure(err)
		return
	}
	we.String("run.state", string(run.State))
	d.dispatch(*run)
	we.Success()
}

// dispatch acts on a run's state.
func (d *Dispatcher) dispatch(run model.Run) {
	switch run.State {
	case model.RunStateWaiting:
		d.arm(run)
	case model.RunStateQueued:
		d.disarm(run.ID)
		queuedAt := run.CreatedAt
		if run.QueuedAt != nil {
			queuedAt = *run.QueuedAt
		}
		d.scheduler.Offer(run.ID, queuedAt)
	case model.RunStateFinished, model.RunStateCancelled:
		d.disarm(run.ID)
		d.scheduler.Withdraw(run.ID)
		d.executions.Cancel(run.ID)
		d.logs.End(run.ID)
	case model.RunStateRunning:
	}
}

// arm sets the deadline of a waiting run, once: its request time plus WaitingDeadline (B66).
func (d *Dispatcher) arm(run model.Run) {
	d.mutex.Lock()
	if _, armed := d.deadlines[run.ID]; armed || d.stopped {
		d.mutex.Unlock()
		return
	}
	d.deadlines[run.ID] = func() bool { return false } // claimed; the timer replaces it below
	d.mutex.Unlock()
	delay := max(0, run.CreatedAt.Add(d.deadline).Sub(d.now()))
	stop := d.afterFunc(delay, func() { d.goOwned(func() { d.expire(run.ID) }) })
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if _, claimed := d.deadlines[run.ID]; claimed {
		d.deadlines[run.ID] = stop
		return
	}
	stop() // disarmed while it was armed
}

func (d *Dispatcher) disarm(run uuid.UUID) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if stop, armed := d.deadlines[run]; armed {
		stop()
		delete(d.deadlines, run)
	}
}

// expire cancels a run whose push did not arrive in time (a unit of work of its own).
func (d *Dispatcher) expire(id uuid.UUID) {
	d.mutex.Lock()
	ctx := d.ctx
	delete(d.deadlines, id)
	d.mutex.Unlock()
	we := wideevent.Begin(d.emitter, "run.expire")
	defer we.Emit()
	we.UUID("run.id", id)
	_, err := d.runs.Abort(wideevent.NewContext(ctx, we), id, model.SummaryNoPush)
	switch {
	case errors.Is(err, model.ErrConflict):
		we.String("run.expire", "the run moved on").Success()
	case err != nil:
		we.Failure(err)
	default:
		we.String("run.expire", model.SummaryNoPush).Success()
	}
}

// startExecution is the Scheduler's Start: the run executes on a goroutine of its own and
// frees its slot when done.
func (d *Dispatcher) startExecution(run uuid.UUID) {
	d.mutex.Lock()
	ctx := d.ctx
	d.mutex.Unlock()
	if ctx == nil || ctx.Err() != nil {
		return
	}
	d.goOwned(func() {
		defer d.scheduler.Done(run)
		d.executions.Execute(ctx, run)
	})
}
