package service

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/govengers/builder/internal/client/git"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// Admit holds the admission of a run's pushes, as a push does, for tests outside the package.
func (s *IntakeService) Admit(ctx context.Context, run uuid.UUID) (func(), error) {
	return s.admit(ctx, run, true)
}

// Offer hands a run to the dispatcher's scheduler as a queued run's change does, for tests
// outside the package.
func (d *Dispatcher) Offer(run uuid.UUID) {
	d.agents.Offer(model.Run{ID: run}, time.Now())
}

// ResumeSplits recovers the split runs as a resynchronisation does.
func (d *Dispatcher) ResumeSplits(ctx context.Context) error {
	_, err := d.resumeSplits(ctx)
	return err
}

// OnCopying calls hook as the build's log is about to be followed.
func (s *UnitLogService) OnCopying(hook func()) { s.copying = hook }

// ErrDeadlineLost is what an intake answers whose caller lost its claim on the run.
var ErrDeadlineLost = errDeadlineLost

// ListsUnitLogs says whether a listing of the owed logs runs or was asked for.
func (d *Dispatcher) ListsUnitLogs() bool { return d.unitLogs.listing.again(uuid.Nil) != nil }

// OffersInFlight is how many agents the units' source is being asked for.
func (d *Dispatcher) OffersInFlight() int {
	agents := d.agents.(*AgentDispatch)
	agents.mutex.Lock()
	defer agents.mutex.Unlock()
	return len(agents.offering)
}

// WelcomeAwaitsWrites says whether a hello of this dispatcher's agents waits for the assignments
// in flight. The wait leaves no other trace than its goroutine.
func (d *Dispatcher) WelcomeAwaitsWrites() bool {
	stacks := make([]byte, 1<<20)
	for {
		if written := runtime.Stack(stacks, true); written < len(stacks) {
			waiting := fmt.Sprintf("(*AgentDispatch).awaitAssignments(%p", d.agents.(*AgentDispatch)) //nolint:forcetypeassert // the dispatcher on agents
			return strings.Contains(string(stacks[:written]), waiting)
		}
		stacks = make([]byte, 2*len(stacks))
	}
}

// Lists says whether a listing of the owed logs runs or was asked for.
func (s *UnitLogService) Lists() bool { return s.listing.again(uuid.Nil) != nil }

// Held says whether the project's lock is taken now.
func (l *ProjectLocks) Held(project uuid.UUID) bool {
	token, known := l.locks.Load(project)
	return known && len(token.(chan struct{})) == 1 //nolint:forcetypeassert // the map holds these only
}

// VerdictPending says whether a report of the run is on its way to its verdict.
func (d *Dispatcher) VerdictPending(run uuid.UUID) bool {
	agents := d.agents.(*AgentDispatch)
	agents.mutex.Lock()
	defer agents.mutex.Unlock()
	for registered := range agents.verdicts {
		if registered.run == run {
			return true
		}
	}
	return false
}

// OnFound calls hook once FollowUnit read the attempt, before it follows the attempt's log.
func (s *LogService) OnFound(hook func()) { s.found = hook }

// RecoverCopies takes up the copies of what just ended, as a starting leader does.
func (d *Dispatcher) RecoverCopies(ctx context.Context) []error {
	return d.agents.(*AgentDispatch).recoverCopies(ctx)
}

// Resynchronise reads the record again as the feed's reconnect does.
func (d *Dispatcher) Resynchronise(ctx context.Context) { d.resynchronise(ctx) }

// TakeSlot takes the run's slot as a start does, before the loop that takes starts looked at it.
func (d *Dispatcher) TakeSlot(run uuid.UUID) {
	d.agents.(*localAgents).scheduler.Reserve(run)
}

// TurnAway runs the turn-away of a run whose leftover was held when its start came.
func (d *Dispatcher) TurnAway(ctx context.Context, run uuid.UUID) {
	d.agents.(*localAgents).turnAway(ctx, run)
}

// OfferQueued offers a queued run as its change does: its lookup of an answer first.
func (d *Dispatcher) OfferQueued(ctx context.Context, run model.Run) {
	d.offer(ctx, run)
}

// LookupOf says whether the run's lookup waits in the order and whether it began.
func (d *Dispatcher) LookupOf(run uuid.UUID) (waiting, started bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	pending, waiting := d.lookups[run]
	return waiting, waiting && pending.started
}

// HoldRebuilds makes every rebuild's read wait: started gets a value as a read begins, and the
// read ends, with no runs, at a value sent to release. Set it before Run.
func (s *FiguresService) HoldRebuilds() (started <-chan struct{}, release chan<- struct{}) {
	begun, ended := make(chan struct{}, 4), make(chan struct{})
	s.read = func(ctx context.Context, _, _ time.Time, _ func([]model.Run) error) error {
		begun <- struct{}{}
		select {
		case <-ended:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return begun, ended
}

// OnArm calls hook with every wait Run arms. Set it before Run.
func (s *FiguresService) OnArm(hook func(wait time.Duration)) {
	s.armed = hook
}

// RecordCancelledStages writes a cancelled run's stages as an execution that saw the cancel does.
func (s *ExecutionService) RecordCancelledStages(server context.Context, run uuid.UUID, stages model.Stages) {
	s.recordCancelledStages(server, run, stages)
}

// KeepVerdict leaves the outcome file an execution writes before the record has its verdict.
func (s *ExecutionService) KeepVerdict(run uuid.UUID, outcome model.Outcome, stages model.Stages) error {
	return saveOutcome(s.logs.Directory(run), keptOutcome{Outcome: outcome, Stages: &stages})
}

// KeepStages leaves the stages-only outcome file an execution of a cancelled run writes before the
// record has its stages.
func (s *ExecutionService) KeepStages(run uuid.UUID, stages model.Stages) error {
	return saveOutcome(s.logs.Directory(run), keptOutcome{Stages: &stages, Cancelled: true})
}

// KeepPendingStages leaves a cancelled run's stages-only outcome file pending, as a write the record
// refused for longer than the execution's budget does.
func (s *ExecutionService) KeepPendingStages(run uuid.UUID, stages model.Stages) error {
	if err := s.KeepStages(run, stages); err != nil {
		return err
	}
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.pendingStages[run] = struct{}{}
	return nil
}

// SettleCancelled writes the pending stages as the change feed's return does.
func (s *ExecutionService) SettleCancelled(ctx context.Context) { s.settleCancelled(ctx) }

// FactAttemptTimeout bounds one attempt of the fact service's work, a day's rollup among them.
const FactAttemptTimeout = factAttemptTimeout

// CountsAtOnce is the bound of the counts of trees at once (B92).
const CountsAtOnce = countsAtOnce

// DefaultRecoveryTimeout is the recovery window of a push's taking when none is set (B66).
const DefaultRecoveryTimeout = defaultRecoveryTimeout

// KeepReserve is the part of a push's recovery window the service keeps for keeping it.
func (s *IntakeService) KeepReserve() time.Duration { return s.keepReserve() }

// DefaultKeepReserve is the keep's part of a recovery window when none is set (B92).
var DefaultKeepReserve = defaultKeepReserve

// Counts answers how many runs execute and how many wait for a slot.
func (d *Dispatcher) Counts() (executing, waiting int) {
	return d.agents.Counts()
}

// KeepUnread bounds the runs kept for another read; set it before Run.
func (d *Dispatcher) KeepUnread(runs int) {
	d.maximumUnread = runs
}

// OnSync calls hook with the run directory of every saved outcome the service syncs, before it
// syncs it. Set it before the service executes.
func (s *ExecutionService) OnSync(hook func(directory string)) {
	s.syncOutcome = func(directory string) error {
		hook(directory)
		return syncOutcome(directory)
	}
}

// Finish records the outcome of a run as an execution that decided it does.
func (s *ExecutionService) Finish(ctx, server context.Context, run *model.Run, outcome model.Outcome) string {
	return s.finish(ctx, server, run, nil, ending{outcome: outcome, started: true, stages: &model.Stages{}})
}

// FinishRecovered writes a verdict a stopped server left to the record, as the startup does.
func (d *Dispatcher) FinishRecovered(ctx context.Context, run uuid.UUID, outcome model.Outcome) error {
	return d.finishRecovered(ctx, ctx, model.Run{ID: run}, keptOutcome{Outcome: outcome})
}

// Stop stops what the dispatcher started and waits for it, as the end of Run does.
func (d *Dispatcher) Stop() {
	d.stop()
}

// OnSettledIdle calls hook each time a settling of kept stages went idle. Set it before Run.
func (d *Dispatcher) OnSettledIdle(hook func()) {
	d.settledIdle = hook
}

// SettleStages asks for a settling of kept stages, as a run's end in the record does.
func (d *Dispatcher) SettleStages(ctx context.Context) { d.settleStages(ctx) }

// FailSyncs makes every sync of a saved outcome fail with err. Set it before the service executes.
func (s *ExecutionService) FailSyncs(err error) {
	s.syncOutcome = func(string) error { return err }
}

// CountWaiters is how many callers wait for the count of tree under way.
func (s *RunService) CountWaiters(project uuid.UUID, tree string) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if current, found := s.flights[flightKey{project: project, tree: tree}]; found {
		return current.waiters
	}
	return 0
}

// KeepForCount keeps a landed push whose count found no free count, as its push's answer does.
func (s *IntakeService) KeepForCount(ctx context.Context, push Push) error {
	return s.keepForCount(ctx, push)
}

// WaitingCounts is how many landed pushes wait for a free count.
func (s *IntakeService) WaitingCounts() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.waitingCounts)
}

// OnEndRead replaces the read of a run whose end met a verdict or a start before the change feed
// told it. Set it before the service executes.
func (s *ExecutionService) OnEndRead(read func(ctx context.Context, id uuid.UUID) (*model.Run, error)) {
	s.readEnd = read
}

// EndedCause is the cause Cancel gives an execution whose run ended in the record in state.
func EndedCause(state model.RunState) error { return runEndedError{state: state} }

// CountsWaitingForAWindow is how many counts wait, without a slot, for a window to end.
func (s *RunService) CountsWaitingForAWindow() int { return int(s.windowWaits.Load()) }

// CountSlotsInUse is how many of the counts' slots are taken.
func (s *RunService) CountSlotsInUse() int { return len(s.counts) }

// ReadChange reads a run as a change of the feed is read: one unit of work, run.change.
func (d *Dispatcher) ReadChange(ctx context.Context, id uuid.UUID) (model.Run, error) {
	return d.read(ctx, id)
}

// RollUp runs the rollup pass the fact service's loop runs after a batch, for tests.
func (s *FactService) RollUp(ctx context.Context) {
	s.rollUp(ctx)
}

// UsesImageCaches says whether the run's use of its image's caches is noted (imagecache.Uses).
func (s *ExecutionService) UsesImageCaches(run uuid.UUID) bool {
	used := s.cacheUse.Uses(run)
	return used
}

// NewRoomLedgerOf is a ledger of a volume whose free space free answers, with no memory bound.
func NewRoomLedgerOf(free func() (int64, error)) *RoomLedger {
	return &RoomLedger{free: free, memory: func() (int64, bool) { return 0, false }}
}

// StandInKey is the key that stands in for an absent webhook secret.
func (s *WebhookService) StandInKey() []byte {
	return s.standIn
}

// HoldsUnit says whether the agents' dispatch holds a build's or unit's assignment.
func (d *Dispatcher) HoldsUnit(id uuid.UUID) bool {
	_, held := d.agents.(*AgentDispatch).unitAssignment(id)
	return held
}

// DeliveredOf is the agent's receipt of an assignment as the agents' dispatch saw it.
func (d *Dispatcher) DeliveredOf(id uuid.UUID) *time.Time {
	return d.agents.(*AgentDispatch).delivered(id)
}

// HoldsFetchState says whether the leading period keeps admission state for the project, as a
// taken request does.
func (s *OriginService) HoldsFetchState(project uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	_, found := s.states[project]
	return found
}

// CompareOnResync runs the following goroutine's work on a resync, on the caller's goroutine.
func (s *OriginService) CompareOnResync(ctx context.Context) {
	changes := newProjectChanges()
	changes.onResync()
	s.compareChanges(ctx, changes)
}

// LimitOf is the most runs of the project the Agents start at once, 0 for no limit.
func (d *Dispatcher) LimitOf(project uuid.UUID) int {
	switch agents := d.agents.(type) {
	case *AgentDispatch:
		agents.mutex.Lock()
		defer agents.mutex.Unlock()
		return agents.queue.limits[project]
	case *localAgents:
		agents.scheduler.mutex.Lock()
		defer agents.scheduler.mutex.Unlock()
		return agents.scheduler.queue.limits[project]
	}
	return 0
}

// ServerExecutes switches a run service to EXECUTION=server, as a restart with it would.
func ServerExecutes(runs *RunService) { runs.serverExecutes = true }

// IntakeAskedAgain says whether the run's intake retry was asked for while it ran (takeRef).
func (d *Dispatcher) IntakeAskedAgain(run uuid.UUID) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.taking[run]
}

// ParkedAfterPush is how many wait for the run's intake to be let go (AfterPush).
func (s *IntakeService) ParkedAfterPush(run uuid.UUID) int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if current, found := s.admissions[run]; found {
		return len(current.after)
	}
	return 0
}

// Running says whether a fetch of the project is admitted and not ended.
func (s *OriginService) Running(project uuid.UUID) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	state, found := s.states[project]
	return found && state.running
}

// LastStart is when the project's last fetch was admitted.
func (s *OriginService) LastStart(project uuid.UUID) time.Time {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.state(project).lastStart
}

// SetRoomFree replaces what the data volume's ledger reads as free.
func (s *OriginService) SetRoomFree(free func() (int64, error)) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.room = NewRoomLedgerOf(free)
}

// Resync is what the change feed's resynchronisation does.
func (d *Dispatcher) Resync() { d.onResync() }

// pausingPublication acts inside a publication: after its refs moved, and in place of its import.
type pausingPublication struct {
	publishingRepositories
	published func()
	importing func() error
}

func (p *pausingPublication) PackCount(project uuid.UUID) (int, error) {
	if p.published != nil {
		p.published()
	}
	return p.publishingRepositories.PackCount(project)
}

func (p *pausingPublication) ImportMirror(project uuid.UUID, fetched *git.MirrorFetched) error {
	if p.importing != nil {
		if err := p.importing(); err != nil {
			return err
		}
	}
	return p.publishingRepositories.ImportMirror(project, fetched)
}

// OnPublication has published called after a publication moved the refs, before it returns, and
// importing before each import, whose error it then is. Set while no fetch runs.
func (s *OriginService) OnPublication(published func(), importing func() error) {
	s.publisher.repositories = &pausingPublication{publishingRepositories: s.publisher.repositories, published: published, importing: importing}
}

// WrapPins replaces what holds a run's commit.
func (s *RunService) WrapPins(wrap func(Pins) Pins) { s.pins = wrap(s.pins) }

// Waits says whether a Settle found nothing more to do yet: the log stays owed.
func Waits(err error) bool {
	var pending *pendingError
	return errors.As(err, &pending)
}

// TakeUnit makes an assignment the dispatch's, as the planning's source hands it out.
func (d *Dispatcher) TakeUnit(assignment model.Assignment) {
	agents := d.agents.(*AgentDispatch)
	agents.mutex.Lock()
	defer agents.mutex.Unlock()
	agents.takeUnit(assignment, agents.unitRuns)
}

// UnitEnded tells the dispatch the record holds the end of the fence of an assignment.
func (d *Dispatcher) UnitEnded(id, agent uuid.UUID, fence int64) {
	d.agents.(*AgentDispatch).unitEnded(model.Assignment{ID: id, Fence: fence, State: model.AssignmentStateFinished}, agent, fence)
}

// ReserveOfTheRecoveryWindow is what an intake keeps of its recovery window for after the count.
func (s *IntakeService) ReserveOfTheRecoveryWindow() time.Duration { return s.keepReserve() }

// OnStandingRead calls hook once a waiting reader of an attempt's log read how the attempt stands.
// Set it before the service is read from.
func (s *LogService) OnStandingRead(hook func()) { s.standingRead = hook }

// OnClaim calls hook with every claim asked of the mender's dispatch, before it is made.
func (m *LogMender) OnClaim(hook func(logs []OwedLog)) {
	claim := m.claim
	m.claim = func(ctx context.Context, logs []OwedLog) {
		hook(logs)
		if claim != nil {
			claim(ctx, logs)
		}
	}
}

// BoundAnnouncements bounds the announcements of moved runs by within, for tests outside the
// package.
func (d *Dispatcher) BoundAnnouncements(within func(context.Context, time.Duration) (context.Context, context.CancelFunc)) {
	d.agents.(*AgentDispatch).announcingWithin = within
}

// AfterNextRunningRead calls hook once, when the dispatch has read an agent's running runs and
// before it takes them.
func (d *Dispatcher) AfterNextRunningRead(hook func()) {
	agents := d.agents.(*AgentDispatch)
	read, once := agents.runningOf, sync.Once{}
	agents.runningOf = func(ctx context.Context, agent uuid.UUID) ([]model.Run, error) {
		running, err := read(ctx, agent)
		once.Do(hook)
		return running, err
	}
}

// BeforeNextMovedAnnouncement calls hook once, before the dispatch announces a moved run.
func (d *Dispatcher) BeforeNextMovedAnnouncement(hook func()) {
	agents := d.agents.(*AgentDispatch)
	announce, once := agents.announceQueued, sync.Once{}
	agents.announceQueued = func(ctx context.Context, run uuid.UUID) error {
		once.Do(hook)
		return announce(ctx, run)
	}
}

// Reread reads the record again as the end of a pause does (Agents.Resumed).
func (d *Dispatcher) Reread(ctx context.Context) []error { return d.agents.Resumed(ctx) }

// AfterNextMoveOff calls hook once, when the write that moves a run off its agent has committed and
// before the dispatch takes it.
func (d *Dispatcher) AfterNextMoveOff(hook func()) {
	agents := d.agents.(*AgentDispatch)
	move, once := agents.moveRunOff, sync.Once{}
	agents.moveRunOff = func(ctx context.Context, id uuid.UUID, moved model.Moved, fence int64) (*model.Run, error) {
		run, err := move(ctx, id, moved, fence)
		once.Do(hook)
		return run, err
	}
}

// AfterNextTake calls hook once, when a run's assignment is written and before the dispatch
// registers it.
func (d *Dispatcher) AfterNextTake(hook func()) {
	agents := d.agents.(*AgentDispatch)
	take, once := agents.takeRun, sync.Once{}
	agents.takeRun = func(ctx context.Context, id uuid.UUID, given AgentTake) (*model.Run, error) {
		run, err := take(ctx, id, given)
		once.Do(hook)
		return run, err
	}
}

// MarkNextRunRead has the dispatch read a run, the next time it does, with the context mark answers.
func (d *Dispatcher) MarkNextRunRead(mark func(context.Context) context.Context) {
	agents := d.agents.(*AgentDispatch)
	read, marked := agents.readRun, atomic.Bool{}
	agents.readRun = func(ctx context.Context, id uuid.UUID) (*model.Run, error) {
		if marked.CompareAndSwap(false, true) {
			return read(mark(ctx), id)
		}
		return read(ctx, id)
	}
}

// MarkNextRunningRead is MarkNextRunRead for the read of an agent's running runs.
func (d *Dispatcher) MarkNextRunningRead(mark func(context.Context) context.Context) {
	agents := d.agents.(*AgentDispatch)
	read, marked := agents.runningOf, atomic.Bool{}
	agents.runningOf = func(ctx context.Context, agent uuid.UUID) ([]model.Run, error) {
		if marked.CompareAndSwap(false, true) {
			return read(mark(ctx), agent)
		}
		return read(ctx, agent)
	}
}

// AroundLook runs before and after around every read of the record for work that goes last: what
// after changes is in the record before the walk of that look writes. Set as the dispatch is made.
func (d *AgentDispatch) AroundLook(before, after func()) {
	read := d.blockingProjects
	d.blockingProjects = func(ctx context.Context) ([]string, error) {
		before()
		blocking, err := read(ctx)
		after()
		return blocking, err
	}
}
