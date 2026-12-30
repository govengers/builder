package service

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// ErrRecordUnread is a Reconcile's or Resumed's failure to read the record it starts from: the
// dispatcher's establishment fails with it and is tried again, rather than serve from half of it.
var ErrRecordUnread = errors.New("the record of the agents' work could not be read")

// Agents is where the dispatcher's queued runs execute (design B80): the dispatcher keeps the
// record's side (lookups, deadlines, the reconciliation of the rows) and hands a run that the
// record did not answer to Agents, which owns the slots. Version 1 has two implementations,
// chosen by EXECUTION: M1's executor in the server's process (server, localAgents) and the agents'
// hub (agent, W8d).
type Agents interface {
	// Offer takes a queued run: it starts when a slot is free, else it waits for its turn (B139).
	// An earlier failed read of the run to execute it is forgotten: it is read anew.
	Offer(run model.Run, queuedAt time.Time)
	// Reddened says a part of the split run ended red at redAt: its parts, waiting now or offered
	// later, go behind all other waiting work (B139). It is called for each part the server ends
	// red before anything frees its slot, and with every read of a run whose split run has one.
	Reddened(split uuid.UUID, redAt time.Time)
	// Withdraw drops a run that ended in the record from the slots and stops it.
	Withdraw(run model.Run)
	// OwesLog says whether an agent may still send bytes of the ended run's log for which no
	// writer is open yet: its log is not complete then, however it looks (B89).
	OwesLog(run uuid.UUID) bool
	// Held says whether something of an earlier execution of the run still holds it back.
	Held(run uuid.UUID) bool
	// Executing answers the runs that execute now; Unreadable the runs whose read to execute
	// them failed for good, which wait for their next change or resynchronisation.
	Executing() []uuid.UUID
	Unreadable() []uuid.UUID
	// Keeps says whether a run the record holds running at the start is Agents' own to settle
	// (an agent's run waits for its agent's hello, B85, B86); the dispatcher finishes the others
	// as B66 says.
	Keeps(run model.Run) bool
	// Slots answers the slots in use and their total; Counts the runs executing and waiting.
	Slots() (inUse, total int)
	Counts() (executing, waiting int)
	// Limit sets the most runs of each project executing at once, none for a project without an
	// entry, and gives the free slots away anew (B139).
	Limit(limits map[uuid.UUID]int)
	// Pause holds every free slot while the server does not lead (B81).
	Pause(paused bool)
	// Hold holds every free slot while the queue of the record is not yet all offered, with the
	// limits (B139). It holds nothing else: deadlines go on.
	Hold(held bool)
	// Ready says why Agents cannot run with all of its slots or failed to read a run for good,
	// nil when neither.
	Ready() error
	// Reconcile settles at the start what an earlier server left of the executions (B66).
	Reconcile(ctx, server context.Context) []error
	// Resumed reads the Agents' runs again after a pause, before anything is dispatched (B81).
	Resumed(ctx context.Context) []error
	// Run executes the started runs on ctx until it ends, or answers why it could not; Stop ends
	// every start after it.
	Run(ctx context.Context) error
	Stop()
}

// localAgents is M1's execution in the server's own process (EXECUTION=server): the Scheduler's
// slots, the ExecutionService and the leftover sandboxes of the container runtime.
type localAgents struct {
	scheduler  *Scheduler
	executions *ExecutionService
	sandboxes  Sandboxes
	logs       *runlog.Logs
	emitter    wideevent.Emitter
	afterFunc  func(delay time.Duration, work func()) (stop func() bool)
	// goOwned runs work on a goroutine the dispatcher waits for; redispatch reads a run again and
	// acts on it (a queued run whose leftover went).
	goOwned    func(work func())
	redispatch func(ctx context.Context, run uuid.UUID)
	// starts carries the runs the Scheduler gave a slot to Run, which executes them on its
	// context; closed ends a send after Run stopped.
	starts  chan uuid.UUID
	closed  chan struct{}
	closing sync.Once
	mutex   sync.Mutex
	// stuck are leftover sandboxes whose removal failed, each holding a slot; unknownLeftovers is
	// a runtime that could not list them, which holds every slot.
	stuck            map[uuid.UUID]uuid.UUID // leftover run -> the holder of its slot
	unknownLeftovers bool
	// blockingProjects reads what holds back the work that goes last (B174).
	blockingProjects func(ctx context.Context) ([]string, error)
}

// localAgentsOptions are what localAgents needs of the dispatcher.
type localAgentsOptions struct {
	executions   *ExecutionService
	sandboxes    Sandboxes
	logs         *runlog.Logs
	emitter      wideevent.Emitter
	afterFunc    func(delay time.Duration, work func()) (stop func() bool)
	slots        int
	slotsChanged func()
	goOwned      func(work func())
	redispatch   func(ctx context.Context, run uuid.UUID)
	// blockingProjects reads what holds back the work that goes last (B174).
	blockingProjects func(ctx context.Context) ([]string, error)
}

func newLocalAgents(options localAgentsOptions) (*localAgents, error) {
	agents := &localAgents{
		executions: options.executions, sandboxes: options.sandboxes, logs: options.logs, emitter: options.emitter, afterFunc: options.afterFunc,
		goOwned: options.goOwned, redispatch: options.redispatch, blockingProjects: options.blockingProjects, starts: make(chan uuid.UUID), closed: make(chan struct{}),
		stuck: map[uuid.UUID]uuid.UUID{},
	}
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: options.slots, Start: agents.startExecution, Changed: options.slotsChanged})
	if err != nil {
		return nil, err
	}
	agents.scheduler = scheduler
	return agents, nil
}

// Offer implements Agents.
func (a *localAgents) Offer(run model.Run, queuedAt time.Time) {
	a.executions.forgetUnreadable(run.ID) // offered again: an execution reads it anew
	a.scheduler.offer(waitingRun{
		run: run.ID, project: run.ProjectID, queuedAt: run.TurnAt(queuedAt), split: splitOf(run), first: run.First, yields: run.Last,
	})
}

// Reddened implements Agents.
func (a *localAgents) Reddened(split uuid.UUID, redAt time.Time) { a.scheduler.reddened(split, redAt) }

// splitOf is a part's split run, uuid.Nil for a run that is no part.
func splitOf(run model.Run) uuid.UUID {
	if run.ParentRun == nil {
		return uuid.Nil
	}
	return *run.ParentRun
}

// Withdraw implements Agents: the run leaves the Scheduler and its execution stops.
func (a *localAgents) Withdraw(run model.Run) {
	a.scheduler.Withdraw(run.ID)
	a.executions.Cancel(run.ID, run.State) // drops a failed read of it too
}

// OwesLog implements Agents: no agent, and an execution of this server holds its log's writer
// from before its command.
func (a *localAgents) OwesLog(uuid.UUID) bool { return false }

// Held implements Agents: a leftover sandbox of the run is still being removed.
func (a *localAgents) Held(run uuid.UUID) bool { return a.leftBehind(run) }

// Executing implements Agents.
func (a *localAgents) Executing() []uuid.UUID { return a.executions.Executing() }

// Unreadable implements Agents.
func (a *localAgents) Unreadable() []uuid.UUID { return a.executions.unreadableRuns() }

// Keeps implements Agents: M1 keeps no run across a start; every running run is the
// dispatcher's to finish from its kept verdict, or errored (B66).
func (a *localAgents) Keeps(model.Run) bool { return false }

// Slots implements Agents: the slots in use, by runs and by leftovers the runtime keeps, and
// their total.
func (a *localAgents) Slots() (inUse, total int) {
	executing, _ := a.scheduler.Counts()
	return executing, a.scheduler.Slots()
}

// Counts implements Agents.
func (a *localAgents) Counts() (executing, waiting int) { return a.scheduler.Counts() }

// Limit implements Agents.
func (a *localAgents) Limit(limits map[uuid.UUID]int) { a.scheduler.Limit(limits) }

// Pause implements Agents.
func (a *localAgents) Pause(paused bool) { a.scheduler.Pause(paused) }

// Hold implements Agents.
func (a *localAgents) Hold(held bool) { a.scheduler.Hold(held) }

// Ready implements Agents: not while a leftover sandbox the runtime did not remove holds a slot,
// or while the runtime cannot be asked for them (readiness, design B66).
func (a *localAgents) Ready() error {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	switch {
	case a.unknownLeftovers:
		return errors.New("the runtime cannot be asked for leftover sandboxes; no run starts")
	case len(a.stuck) > 0:
		return fmt.Errorf("%d leftover sandboxes could not be removed; each holds a slot", len(a.stuck))
	}
	if err := a.executions.unreadableError(); err != nil {
		return fmt.Errorf("an execution's read of the record failed for good; its run stays queued: %w", err)
	}
	return nil
}

// Reconcile implements Agents: reconcileSandboxes.
// Resumed implements Agents: the executions of this server went on through the pause.
func (*localAgents) Resumed(context.Context) []error { return nil }

func (a *localAgents) Reconcile(ctx, server context.Context) []error {
	return a.reconcileSandboxes(ctx, server)
}

// Run implements Agents: executeStarts, and the look for work that goes last (lastidle.go).
func (a *localAgents) Run(ctx context.Context) error {
	go watchIdle(ctx, a.lookLast)
	a.executeStarts(ctx)
	return nil
}

// Stop implements Agents: no start is taken any more.
func (a *localAgents) Stop() { a.closeStarts() }

// lookLast reads the record while a run that goes last waits and starts it when nothing else is
// on its way. The record holds a run queued until its sandbox stands, so the start itself asks
// nothing more: what arrives during the look arrived after.
func (a *localAgents) lookLast(ctx context.Context) {
	var err error
	defer reportLook(a.emitter, &err)
	waits, period := a.scheduler.lastWaits()
	if !waits {
		return
	}
	found, err := lookAt(ctx, a.blockingProjects)
	if err == nil {
		found.period = period
		a.scheduler.startLast(found)
	}
}

// reconcileSandboxes removes every leftover sandbox and workspace; a leftover the runtime does
// not remove holds a slot (holdLeftover), a runtime that cannot be asked holds them all.
func (a *localAgents) reconcileSandboxes(ctx, server context.Context) []error {
	var failures []error
	leftovers, err := a.sandboxes.Leftovers(ctx)
	if err != nil {
		failures = append(failures, err)
		a.retryLeftovers(server, 1)
	}
	stuck := 0
	for _, leftover := range leftovers {
		if err := a.sandboxes.RemoveLeftover(ctx, leftover); err != nil {
			failures = append(failures, err)
			stuck++
			a.holdLeftover(server, leftover, 1)
		}
	}
	workspaces, err := filepath.Glob(filepath.Join(a.logs.Root(), "*", "workspace"))
	failures = append(failures, err)
	for _, workspace := range workspaces {
		failures = append(failures, removeTree(workspace))
	}
	wideevent.FromContext(ctx).Int("reconcile.leftover_sandboxes", len(leftovers)).Int("reconcile.leftovers_stuck", stuck).
		Int("reconcile.workspaces", len(workspaces))
	return failures
}

// holdLeftover keeps one slot taken for a leftover sandbox the runtime did not remove and tries
// again after a backoff, a deadline timer each time, on exactly the ids it found; the slot is
// freed once it is gone, so the runs executing and the sandboxes alive never exceed the slots
// (B71), and a queued run of that id waits for it. Readiness reports it.
func (a *localAgents) holdLeftover(ctx context.Context, leftover model.Leftover, attempt int) {
	run := leftover.Run
	a.mutex.Lock()
	holder, held := a.stuck[run]
	if !held {
		// A slot of its own, not the run's: a queued run of that id is still offered.
		holder = uuid.New()
		a.stuck[run] = holder
	}
	a.mutex.Unlock()
	if !held {
		a.scheduler.Reserve(holder)
		// A queued run of that id that waits for a slot must not get one before its leftover is
		// gone (it is offered again then).
		a.scheduler.Withdraw(run)
	}
	a.afterFunc(backoff(attempt), func() {
		a.goOwned(func() {
			we := wideevent.Begin(a.emitter, "startup.leftover")
			defer we.Emit()
			we.UUID("run.id", run).Int("leftover.attempt", attempt+1)
			if err := a.sandboxes.RemoveLeftover(wideevent.NewContext(ctx, we), leftover); err != nil {
				we.Err("leftover.error", err).Bool("degraded", true).Success()
				a.holdLeftover(ctx, leftover, attempt+1)
				return
			}
			a.mutex.Lock()
			delete(a.stuck, run)
			a.mutex.Unlock()
			a.scheduler.Done(holder)
			// A queued run of that id waited for its leftover to go; now it may run.
			a.redispatch(wideevent.NewContext(ctx, we), run)
			we.Success()
		})
	})
}

// retryLeftovers asks the runtime for the leftovers again after a backoff while it could not
// answer; meanwhile every slot stays taken.
func (a *localAgents) retryLeftovers(ctx context.Context, attempt int) {
	a.mutex.Lock()
	a.unknownLeftovers = true
	a.mutex.Unlock()
	a.scheduler.Block(true)
	a.afterFunc(backoff(attempt), func() {
		a.goOwned(func() {
			we := wideevent.Begin(a.emitter, "startup.leftovers")
			defer we.Emit()
			leftovers, err := a.sandboxes.Leftovers(wideevent.NewContext(ctx, we))
			if err != nil {
				we.Err("leftover.error", err).Bool("degraded", true).Success()
				a.retryLeftovers(ctx, attempt+1)
				return
			}
			for _, leftover := range leftovers {
				if err := a.sandboxes.RemoveLeftover(ctx, leftover); err != nil {
					a.holdLeftover(ctx, leftover, 1)
				}
			}
			a.mutex.Lock()
			a.unknownLeftovers = false
			a.mutex.Unlock()
			a.scheduler.Block(false)
			we.Int("reconcile.leftover_sandboxes", len(leftovers)).Success()
		})
	})
}

// startExecution is the Scheduler's Start: it hands the run to executeStarts, which runs it on
// Run's context; after Run stopped it drops it (the run stays queued for the next start).
func (a *localAgents) startExecution(run uuid.UUID) {
	select {
	case a.starts <- run:
	case <-a.closed:
	}
}

// turnAway frees the slot of a run turned away for its held leftover, then reads the held state
// again: a removal that ended meanwhile offered the run while its slot was still taken, which the
// Scheduler ignored, so the offer is made again here.
func (a *localAgents) turnAway(ctx context.Context, run uuid.UUID) {
	a.scheduler.Done(run)
	if !a.leftBehind(run) {
		a.redispatch(ctx, run)
	}
}

// leftBehind says whether a leftover sandbox of the run is still being removed.
func (a *localAgents) leftBehind(run uuid.UUID) bool {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	_, held := a.stuck[run]
	return held
}

// closeStarts ends every send of a start, once.
func (a *localAgents) closeStarts() {
	a.closing.Do(func() { close(a.closed) })
}

// executeStarts executes every run the Scheduler started, each on a goroutine of its own that
// frees its slot when done, until ctx ends.
func (a *localAgents) executeStarts(ctx context.Context) {
	// No start is taken any more: a run the Scheduler offers from now on stays queued for the next
	// server, and its sender does not wait for a receiver that is gone (CON-005).
	defer a.closeStarts()
	for {
		select {
		case <-ctx.Done():
			return
		case run := <-a.starts:
			if a.leftBehind(run) {
				// Its old sandbox is still being removed; the removal offers it again. The slot is
				// freed on a goroutine of its own (freeing it may hand a start back to this loop),
				// and then the held state is read again: a removal that ended meanwhile offered the
				// run while its slot was still taken, so the offer is made again here.
				a.goOwned(func() { a.turnAway(ctx, run) })
				continue
			}
			a.goOwned(func() {
				defer a.scheduler.Done(run)
				a.executions.Execute(ctx, run)
			})
		}
	}
}
