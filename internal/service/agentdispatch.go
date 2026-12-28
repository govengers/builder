package service

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/sharedlook"
)

// AgentDispatch gives the dispatcher's runs to the agents (EXECUTION=agent; design B83, B84): an
// implementation of Agents on the agent hub. A queued run waits for its turn (turns, B139) until an agent that
// reported its image (agentroute.go) has a free slot by the one formula of B84; the guarded assignment moves it to running on that
// agent's current session with its fence raised, and `assign` follows the commit on the agent's
// connection, numbered by the connection's sequence. The agent's `capacity` frames say its free
// slots; its `finished` writes the verdict guarded by its agent and fence (agentverdict.go); a run
// that ended in the record gets `settled`. A welcome waits for the agent's assignments in flight
// and then delivers again every running run of the agent's session that the agent does not hold
// (agentconnection.go).
type AgentDispatch struct {
	assignable     func(run, split uuid.UUID) bool // nil: every run
	hub            *AgentHub
	runs           *RunService
	cacheWriters   CacheWriters
	logs           *runlog.Logs
	emitter        wideevent.Emitter
	attemptTimeout time.Duration
	// announcingWithin bounds one announcement of a moved run, for a test to end it.
	announcingWithin func(context.Context, time.Duration) (context.Context, context.CancelFunc)
	verdictBackoff   func(attempt int) time.Duration

	mutex  sync.Mutex
	ctx    context.Context //nolint:containedctx // Run's, which the writes it starts outlive their callers on
	agents map[uuid.UUID]*dispatchedAgent
	queue  turns // the queued runs without a slot
	// imageWait is how long a run whose image no connected agent reports waits for one, and imageTimer the one timer of the waits' ends, armed
	// at imageTimerEnd (agentroute.go).
	imageWait time.Duration
	// warm remembers from the start of the process which agent last executed each affinity key,
	// for route to prefer; nil where the affinity is off (B155).
	warm *affinityMemory
	// pullWait bounds the wait of a run whose image is being pulled.
	pullWait      time.Duration
	imageTimer    *deadline
	imageTimerEnd time.Time
	// running are the assignments the agents own, by the record, by assignment id (an M3 run's is
	// its run's): their agent and fence. Whether a connection has one is the connection's own
	// (dispatchedAgent.delivered). units are the builds' and units' among them, whose ends move
	// the assignment alone (agentassignment.go).
	running map[uuid.UUID]dispatched
	// commands are the command runs as registered, which deliverLacking sends.
	commands map[uuid.UUID]model.Run
	units    map[uuid.UUID]model.Assignment
	// writing are the runs whose assignment is being written, by agent; inflight counts them per
	// agent, and drained is closed (and replaced) whenever one of them ends.
	writing  map[uuid.UUID]dispatched
	inflight map[uuid.UUID]int
	drained  chan struct{}
	// ended are the runs among writing that the record ended meanwhile: their assign is never sent.
	ended map[uuid.UUID]bool
	// reading counts the reads of the record the dispatch takes up later (a welcome being prepared,
	// a resume); endedMeanwhile are the runs and the builds' and units' assignments that ended while
	// one was, which none of them takes back.
	reading        int
	endedMeanwhile map[uuid.UUID]int64 // the highest fence that ended
	// reads numbers the reads and writes taken up and open are those not ended; markedAt and takenAt
	// say at which each mark was made (beginRead).
	reads    uint64
	open     map[uint64]bool
	markedAt map[uuid.UUID]uint64
	takenAt  map[uuid.UUID]uint64
	// takenMeanwhile are the builds' and units' assignments a write made the dispatch's while such a
	// read ran, which may not show them yet.
	takenMeanwhile map[uuid.UUID]bool
	// verdicts are the agents' verdicts not written yet, by run and agent (agentverdict.go).
	verdicts map[verdictKey]*pendingVerdict
	// pendingResults are the unitResults whose finished has not come yet, their payload kept for
	// the assignment's decision
	// (agentresults.go).
	pendingResults map[resultsKey]pendingResult
	// forgetting are the agents whose forgotten session's hello is being reconciled (B85).
	forgetting map[uuid.UUID]*forgottenHello
	// settling are the assignments that left running in a pause and still wait for their
	// settled: the read of their state failed so far (settleEnded).
	settling      map[uuid.UUID]dispatched
	settlingTries int
	settleArmed   bool        // one retry of settleEnded is armed, at most
	settleStop    func() bool // its timer's stop, for Stop
	// runningRuns reads the record's running runs, each with its first assignment
	// (runningWithAssignments; a test's to drive).
	runningRuns func(ctx context.Context) ([]model.Run, error)
	// readRun reads a run of the record, runningOf an agent's running runs, giveUpOn ends one (the
	// RunService's ByID, RunningOfAgent and GiveUpOnAgent; a test's to drive).
	readRun func(ctx context.Context, id uuid.UUID) (*model.Run, error)
	takeRun func(ctx context.Context, id uuid.UUID, take AgentTake) (*model.Run, error)
	// moveRunOff queues a run again off its agent (RunService.MoveOffAgent).
	moveRunOff func(ctx context.Context, id uuid.UUID, moved model.Moved, fence int64) (*model.Run, error)
	// announceQueued announces a run moved back to the queue (RunService.AnnounceQueued).
	announceQueued func(ctx context.Context, id uuid.UUID) error
	runningOf      func(ctx context.Context, agent uuid.UUID) ([]model.Run, error)
	endedSince     func(ctx context.Context, since time.Time) ([]model.Run, error)
	// endedUnitsSince reads the builds' and units' assignments ended since a time.
	endedUnitsSince func(ctx context.Context, since time.Time) ([]model.Assignment, error)
	// reconciled ends a forget's treatment (the hub's Reconciled; a test's to time).
	reconciled func(ctx context.Context, key, session uuid.UUID, forgottenAt time.Time) error
	giveUpOn   func(ctx context.Context, id uuid.UUID, end model.GiveUp) (*model.Run, error)
	// moveImage writes a stale's move (RunService.ImageMovedOnAgent).
	moveImage func(ctx context.Context, id, agent uuid.UUID, fence int64, digests map[string]string) (*model.Run, error)
	// finishUnit and giveUpUnit end a build's or unit's assignment, heldUnits reads the ones
	// agents hold, heldUnitsOf an agent's (the RunService's; a test's to drive); source decides
	// what their ends mean (PR 4), nil for none.
	// finishOnAgent writes an M3 run's end as its agent reported it (RunService.FinishOnAgent).
	finishOnAgent func(ctx context.Context, id uuid.UUID, verdict model.AgentVerdict) (*model.Run, error)
	finishUnit    func(ctx context.Context, id uuid.UUID, verdict model.AgentVerdict, decided func(ctx context.Context, ended model.Assignment) error) (*model.Assignment, error)
	giveUpUnit    func(ctx context.Context, id uuid.UUID, end model.GiveUp, decided func(ctx context.Context, ended model.Assignment) error) (*model.Assignment, error)
	heldUnits     func(ctx context.Context) ([]model.Assignment, error)
	heldUnitsOf   func(ctx context.Context, agent uuid.UUID) ([]model.Assignment, error)
	// readAssignment reads an assignment of the record (RunService.AssignmentByID).
	readAssignment func(ctx context.Context, id uuid.UUID) (*model.Assignment, error)
	// logCopies are the standbys' copies of the logs, nil without them (B166).
	logCopies LogCopies
	// mender is the other servers' logs on a server with standbys, else nil (B163); ledSince is
	// when this leading period took up the ended logs, claims what is known
	// of the logs claimed in it.
	mender   *LogMender
	ledSince time.Time
	claims   map[logClaimKey]claimState
	reached  map[logClaimKey]int64 // the length an agent's logEnd named of a copy that reached it
	// decided is when what is known of a log was last decided, swept when the old ones were
	// forgotten (rememberLocked).
	decided map[logClaimKey]time.Time
	swept   time.Time
	source  UnitsSource
	// createAssignment writes a unit's new assignment in the source's transaction (ctx's).
	createAssignment func(ctx context.Context, assignment model.Assignment) (*model.Assignment, error)
	// blockingProjects reads what holds back the work that goes last, idleIn refuses it in a
	// transaction (B174). idle is the look of the walk under way, nil outside one (lastidle.go).
	blockingProjects func(ctx context.Context) ([]string, error)
	idleIn           func(ctx context.Context, takes func(project string) bool) error
	idle             *idle
	// offeredLast counts, of offered, the units of runs that go last.
	offeredLast map[uuid.UUID]int
	// takeAgain writes a given-up unit's assignment held again, in the same transaction (B143).
	takeAgain func(ctx context.Context, taken model.Assignment) (*model.Assignment, error)
	// endErrored ends a queued run no agent is given (RunService.EndQueued).
	endErrored func(ctx context.Context, id uuid.UUID, summary string) (*model.Run, error)
	// unitRuns are the running units runs the dispatch knows, by run; offering the agents whose
	// source call runs.
	unitRuns map[uuid.UUID]model.Run
	offering map[uuid.UUID]*unitOffer
	// offered are the units of each project a call of the source holds slots for, not yet taken:
	// they count as executing (B139). Each call gives its own back.
	offered map[uuid.UUID]int
	// turnedAway are, per project, the agents its maximum turned away while calls held places of it
	// that no unit had taken yet (B139): a place that comes back unused is offered to them.
	turnedAway map[uuid.UUID]map[uuid.UUID]bool
	// offeredAnew are the agents offered such a place since the last assign(): no maximum notes them
	// again until then, so calls that get nothing end after one such offer per agent.
	offeredAnew map[uuid.UUID]bool
	// acquisition is when this leadership was acquired (B85), acquisitionTime reads it; promises
	// is the record's promised grace, nil where none is kept, and promised what this leader last
	// read or wrote there (agentbounds.go).
	acquisition     time.Time
	acquisitionTime func() time.Time
	promises        GracePromises
	promised        time.Duration
	// unserved are the units runs' waits for an agent (agentunserved.go).
	unserved map[uuid.UUID]*unservedWait
	// recordSandbox writes the sandbox an assignment's released names (RunService.RecordSandbox).
	recordSandbox func(ctx context.Context, assignment, agent uuid.UUID, fence int64, sandbox string) (bool, error)
	// releases are the agents' released frames whose sandbox is not written yet, written in order by
	// one worker per leading period (recordReleases); a released beyond its bound is dropped.
	releases chan agentReleased
	// graces are the armed graces by agent, backstops the armed backstops by run (B85,
	// agentdeadline.go); afterFunc arms them and the settlements' retry.
	// revoking are the agents whose revocation a check found before Run: their runs end once
	// the dispatch serves.
	revoking  map[uuid.UUID]bool
	graces    map[uuid.UUID]*deadline
	backstops map[uuid.UUID]*deadline
	stopped   bool // Stop: no deadline is armed any more
	afterFunc func(delay time.Duration, work func()) func() bool
	// copies are the runs' log copies being written (agentlog.go); tracks what the runs' launches
	// say (agentmetrics.go).
	copies  map[uuid.UUID]*runCopy
	tracks  map[uuid.UUID]*runTrack
	metrics dispatchMetrics
	stages  StageObserver
	paused  bool
	// settles is what waits to be told of each pair's `settled` (agentsettle.go).
	settles map[settlePair]*settlement
	// holding assigns nothing while the queued runs are not all offered yet (B139); unlike a
	// pause it leaves the deadlines to run.
	holding bool
	pauses  int  // the pauses so far: a drain's answer that one crossed says nothing (B153)
	retry   bool // a retry of the assignment is armed
	// period counts the resumes, with standbys the pauses too (endPeriod): a resume takes over what
	// a build's write or a source's call that began before it was making the dispatch's (owns).
	period uint64
	// leading is what the work of this period runs on with standbys, made at its first use
	// (leadingContext).
	leading    context.Context //nolint:containedctx // ends with the period, not with a call
	endLeading context.CancelFunc
	// confirmations are the commits that confirm the leadership, shared by all who ask (B162).
	sharing       sync.Once
	confirmations sharedlook.Look[struct{}]
}

// dispatched is an assignment an agent owns: its agent, fence and project. One being written has
// no fence yet.
type dispatched struct {
	agent   uuid.UUID
	fence   int64
	project uuid.UUID
	// yields is work of a run that goes last (B174).
	yields bool
	// prepares is set on a writing entry of a part that others need, session on every writing
	// entry: the agent's it is written for.
	prepares bool
	session  uuid.UUID
	// found is set on a writing entry whose commit a resume read.
	found *model.Run
	// generation is that of the log of a holder set aside by a pause: its assignment, which says
	// it, is forgotten meanwhile (B128). 0 for every other.
	generation int64
}

// assignRetry is the wait before a failed assignment is tried again.
const assignRetry = time.Second

// AgentDispatchOptions configure an AgentDispatch. AgentHub, RunService, Logs (the copies of the
// agents' logs, B89) and Emitter are required;
// RecordAttemptTimeout bounds one write or read of the record, zero is 10 s; AfterFunc arms the
// graces and backstops, nil is time.AfterFunc; VerdictBackoff is the wait before a verdict's next
// write after its attempt-th failed, nil is the server's backoff (1 s doubling to 30 s), a test's
// shorter one.
type AgentDispatchOptions struct {
	// Assignable, when set, holds back a run a former leader left until its files are proven
	// (B166, CatchUp.Assignable).
	Assignable           func(run, split uuid.UUID) bool
	AgentHub             *AgentHub
	RunService           *RunService
	Logs                 *runlog.Logs
	Emitter              wideevent.Emitter
	RecordAttemptTimeout time.Duration
	// ImageWait bounds a run's wait for an agent that reported its image: zero is the hub's
	// grace, negative none (a test's).
	ImageWait time.Duration
	// NoAffinity routes without preferring the agent that last executed a run's key (B155); the
	// events still say where each run went.
	NoAffinity bool
	// PullWait bounds the wait of a run whose image an agent pulls, the server's waiting deadline;
	// zero, such a run waits ImageWait as any other.
	PullWait  time.Duration
	AfterFunc func(delay time.Duration, work func()) func() bool
	// Stages observes a verdict's stage durations (the execution's, B8); Registerer and Namespace
	// take the dispatch's metrics. CacheWriters decide `settled`'s promote (B94).
	VerdictBackoff func(attempt int) time.Duration
	CacheWriters   CacheWriters
	Stages         StageObserver
	Registerer     prometheus.Registerer
	// LogCopies, with standbys, has a `settled` wait until one of them has the log (B166).
	LogCopies LogCopies
	Namespace string
	// Units is the planning of units runs (PR 4): their builds' payloads, their units, and what
	// each end, a cancel and a lost agent mean; nil where no units run is executed.
	Units UnitsSource
	// Acquired answers when the leadership was acquired or resumed last, from which the graces
	// count (B85); nil is the time of the reconciliation.
	Acquired func() time.Time
	// GracePromises keeps in the record the grace the agents' fences were told from, so that a
	// leader with a smaller one still honours it (B85); nil keeps none.
	GracePromises GracePromises
	// Mender claims the ended logs that are short here, for the readers and merges of a server
	// with standbys (B163); nil without.
	Mender *LogMender
}

// StageObserver observes the stage durations of a run that finished (ExecutionService).
type StageObserver interface {
	ObserveStages(we *wideevent.Event, run *model.Run)
}

// NewAgentDispatch checks the options and follows the hub's connections.
func NewAgentDispatch(options *AgentDispatchOptions) (*AgentDispatch, error) {
	if options == nil || options.AgentHub == nil || options.RunService == nil || options.Logs == nil || options.Emitter == nil ||
		options.Stages == nil || options.Registerer == nil || options.CacheWriters == nil {
		return nil, errors.New("agent dispatch: AgentHub, RunService, Logs, Emitter, Stages, Registerer and CacheWriters are required")
	}
	metrics, err := newDispatchMetrics(options.Registerer, options.Namespace)
	if err != nil {
		return nil, fmt.Errorf("agent dispatch: register metrics: %w", err)
	}
	dispatch := &AgentDispatch{
		assignable: options.Assignable, hub: options.AgentHub, runs: options.RunService, cacheWriters: options.CacheWriters, logs: options.Logs, emitter: options.Emitter, copies: map[uuid.UUID]*runCopy{},
		tracks: map[uuid.UUID]*runTrack{}, metrics: metrics, stages: options.Stages,
		attemptTimeout: cmp.Or(options.RecordAttemptTimeout, recordAttemptTimeout), verdictBackoff: retryBackoff, announcingWithin: database.BoundContext,
		imageWait: cmp.Or(options.ImageWait, options.AgentHub.Grace()), pullWait: options.PullWait,
		agents: map[uuid.UUID]*dispatchedAgent{}, running: map[uuid.UUID]dispatched{}, units: map[uuid.UUID]model.Assignment{},
		writing: map[uuid.UUID]dispatched{}, inflight: map[uuid.UUID]int{}, drained: make(chan struct{}),
		releases: make(chan agentReleased, releasesQueued),
		ended:    map[uuid.UUID]bool{}, endedMeanwhile: map[uuid.UUID]int64{}, takenMeanwhile: map[uuid.UUID]bool{}, verdicts: map[verdictKey]*pendingVerdict{}, pendingResults: map[resultsKey]pendingResult{}, forgetting: map[uuid.UUID]*forgottenHello{},
		settling: map[uuid.UUID]dispatched{}, readRun: options.RunService.ByID, takeRun: options.RunService.Assign,
		runningOf: options.RunService.RunningOfAgent, announceQueued: options.RunService.AnnounceQueued, moveRunOff: options.RunService.MoveOffAgent, moveImage: options.RunService.ImageMovedOnAgent, giveUpOn: options.RunService.GiveUpOnAgent, recordSandbox: options.RunService.RecordSandbox,
		mender: options.Mender, logCopies: options.LogCopies, ledSince: time.Now(), claims: map[logClaimKey]claimState{}, reached: map[logClaimKey]int64{}, decided: map[logClaimKey]time.Time{},
		finishOnAgent: options.RunService.FinishOnAgent,
		finishUnit:    options.RunService.FinishAssignmentOnAgent, giveUpUnit: options.RunService.GiveUpAssignmentOnAgent,
		heldUnits: options.RunService.HeldUnitAssignments, heldUnitsOf: options.RunService.HeldUnitAssignmentsOfAgent, source: options.Units,
		blockingProjects: options.RunService.BlockingProjects, idleIn: options.RunService.Idle, createAssignment: options.RunService.CreateAssignment, takeAgain: options.RunService.TakeAssignmentAgain, endErrored: options.RunService.EndQueued, unitRuns: map[uuid.UUID]model.Run{}, offering: map[uuid.UUID]*unitOffer{},
		readAssignment:  options.RunService.AssignmentByID,
		endedSince:      options.RunService.EndedOnAgentsSince,
		endedUnitsSince: options.RunService.UnitAssignmentsEndedSince,
		reconciled:      options.AgentHub.Reconciled,
		graces:          map[uuid.UUID]*deadline{}, backstops: map[uuid.UUID]*deadline{}, revoking: map[uuid.UUID]bool{}, afterFunc: options.AfterFunc, acquisitionTime: options.Acquired, promises: options.GracePromises,
	}
	if options.VerdictBackoff != nil {
		dispatch.verdictBackoff = options.VerdictBackoff
	}
	if !options.NoAffinity {
		dispatch.warm = newAffinityMemory(affinityKeys)
	}
	dispatch.runningRuns = dispatch.runningWithAssignments
	if dispatch.afterFunc == nil {
		dispatch.afterFunc = hostAfterFunc
	}
	options.AgentHub.SetObserver(dispatch)
	if options.Mender != nil {
		options.Mender.claim = dispatch.claimOwed
	}
	return dispatch, nil
}

// Offer implements Agents: the run waits for its turn at a free slot of an agent with its image.
func (d *AgentDispatch) Offer(offered model.Run, queuedAt time.Time) {
	run := offered.ID
	d.mutex.Lock()
	_, held := d.running[run]
	_, written := d.writing[run]
	if held || written || d.queue.has(run) {
		d.mutex.Unlock()
		return
	}
	d.queue.add(waitingRun{run: run, queuedAt: queuedAt, splitQueuedAt: offered.SplitQueuedAt, split: splitOf(offered), first: offered.First, yields: offered.Last, project: offered.ProjectID, projectName: offered.Project, image: offered.Image, affinity: affinityOf(offered), follows: len(offered.Files.Needs) > 0, prepares: offered.Files.Prepares, moved: offered.Moved(), offered: time.Now()})
	d.mutex.Unlock()
	d.assign()
}

// Reddened implements Agents.
func (d *AgentDispatch) Reddened(split uuid.UUID, redAt time.Time) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.queue.reddened(split, redAt)
}

// Withdraw implements Agents: a run that ended in the record leaves the queue, and its agent gets
// `settled` (B83), after its welcome; one whose assignment is being written is marked, so its
// assign is never sent, and one ended while a welcome is prepared is in no welcome.
func (d *AgentDispatch) Withdraw(ended model.Run) {
	run := ended.ID
	d.mutex.Lock()
	d.queue.remove(run)
	if _, written := d.writing[run]; written {
		d.ended[run] = true
	}
	d.markEndedMeanwhile(run, endedForGood)
	d.dropVerdicts(run)
	d.disarmBackstop(run)
	held, found := d.running[run]
	if pending, settling := d.settling[run]; settling && !found {
		held, found = pending, true // its settled goes now, below
	}
	delete(d.settling, run)
	complete := func() {}
	if !found && ended.Moved() != nil {
		d.closeCopyUpTo(run, ended.Fence()) // what the agent it left may have opened
	}
	if log, owed := runLogOf(ended); found && owed {
		log.Fence = held.fence
		complete = d.owedLocked(log)
	}
	if found {
		if owesNoLogEnd(ended) {
			d.closeCopyUpTo(run, held.fence)
		} else {
			d.endCopy(run, held)
		}
	}
	delete(d.tracks, run)
	d.unwithhold(run)
	delete(d.running, run)
	delete(d.commands, run)
	agent := d.agents[held.agent]
	_, units := d.unitRuns[run]
	period, leading := d.period, d.leadingContext()
	d.mutex.Unlock()
	complete()
	if found && agent != nil {
		frame := settledFrame(run, held.fence, ended.State, false)
		if d.standbys() {
			go d.tellRead(leading, agent, period, frame, &ended) // the feed waits for no commit
		} else {
			d.tell(agent, period, frame, &ended)
		}
	}
	if units {
		d.unitsRunEnded(run, ended.State)
	}
	d.assign() // its project executes one run less (B139)
}

// Limit implements Agents.
func (d *AgentDispatch) Limit(limits map[uuid.UUID]int) {
	d.mutex.Lock()
	d.queue.limits = limits
	d.mutex.Unlock()
	d.assign()
}

// Holds says whether the agent holds a running assignment of the project (B134), from memory.
func (d *AgentDispatch) Holds(agent, project uuid.UUID) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for id, owner := range d.running {
		if track := d.tracks[id]; owner.agent == agent && track != nil && track.project == project {
			return true
		}
	}
	return false
}

// Unproven implements AgentHoldings: the run of an assignment is its unit's run.
func (d *AgentDispatch) Unproven(agent, project uuid.UUID) bool {
	if d.assignable == nil {
		return false
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for id, owner := range d.running {
		track := d.tracks[id]
		if owner.agent != agent || track == nil || track.project != project {
			continue
		}
		run := id // a command's assignment is its run's
		if unit, found := d.units[id]; found {
			run = unit.Run
		}
		if !d.assignable(run, uuid.Nil) {
			return true
		}
	}
	return false
}

// Assigned says which run the agent's running assignment is of (B144), from memory; false for an
// assignment the agent does not hold.
func (d *AgentDispatch) Assigned(agent, assignment uuid.UUID) (AssignedRun, bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	owner, running := d.running[assignment]
	track := d.tracks[assignment]
	if !running || owner.agent != agent || track == nil || track.project == uuid.Nil {
		return AssignedRun{}, false
	}
	assigned := AssignedRun{Run: assignment, Project: track.project, Fence: owner.fence} // a command's assignment is its run's
	if unit, found := d.units[assignment]; found {
		assigned.Run, assigned.Build = unit.Run, unit.Kind == model.AssignmentKindBuild
	}
	return assigned, true
}

// Held implements Agents: nothing of an earlier execution holds a run back on the server.
func (*AgentDispatch) Held(uuid.UUID) bool { return false }

// Executing implements Agents: the runs the agents own, a build's or unit's by its run, once, and
// the units runs still open or whose build still waits: a resynchronisation reads them, so an end
// the feed missed withdraws them.
func (d *AgentDispatch) Executing() []uuid.UUID {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	runs := make(map[uuid.UUID]bool, len(d.running))
	for id := range d.running {
		if unit, found := d.units[id]; found {
			id = unit.Run
		}
		runs[id] = true
	}
	for run := range d.unitRuns {
		runs[run] = true
	}
	return slices.Collect(maps.Keys(runs))
}

// Unreadable implements Agents: the dispatch reads no run to execute it.
func (*AgentDispatch) Unreadable() []uuid.UUID { return nil }

// Keeps implements Agents: a running run with an agent waits for its agent (B85, B86).
func (*AgentDispatch) Keeps(run model.Run) bool { return run.AgentID != nil }

// Slots implements Agents: the agents' slots in use and in all.
func (d *AgentDispatch) Slots() (inUse, total int) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	for _, agent := range d.agents {
		total += agent.runs
		inUse += agent.runs - max(agent.freeSlots(), 0)
	}
	return inUse, total
}

// Counts implements Agents.
func (d *AgentDispatch) Counts() (executing, waiting int) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return len(d.running), len(d.queue.waiting)
}

// Pause implements Agents: a paused server assigns nothing (B81). With standbys the end of a
// pause, a confirmed resume, is as a takeover to the agents: before anything is dispatched their
// connections are closed, so that each says again what it holds and has finished, and the record,
// confirmed now, decides (B162).
func (d *AgentDispatch) Pause(paused bool) {
	d.mutex.Lock()
	d.paused = paused
	var overdue []func()
	var sends []func()
	if paused {
		d.pauses++
		if d.standbys() {
			d.endPeriod()
			d.leading, d.endLeading = context.WithCancel(context.Background())
			d.endLeading() // until the resume there is no period: what a pause starts ends at once
		}
	} else if d.leading != nil && d.leading.Err() != nil {
		d.leading, d.endLeading = nil, nil // a pause without a resume, as the start's
	}
	rejoin := !paused && d.period > 0 && d.hub.standbys
	if rejoin {
		d.rejoin() // ahead of the settlements: a connection's go with it
	}
	if !paused {
		overdue = d.takeOverdue()
		sends = d.resumeSettlements()
	}
	d.mutex.Unlock()
	for _, send := range sends {
		send()
	}
	if rejoin {
		d.hub.rejoin()
	}
	for _, expired := range overdue {
		go expired()
	}
	if !paused {
		d.assign()
		d.confirmAllDrained()
	}
}

// Hold implements Agents.
func (d *AgentDispatch) Hold(held bool) {
	d.mutex.Lock()
	d.holding = held
	d.mutex.Unlock()
	if !held {
		d.assign()
	}
}

// Ready implements Agents.
func (*AgentDispatch) Ready() error { return nil }

// Reconcile implements Agents: the running runs of agents are the dispatch's to settle; it learns
// them from the record (B85, B86), each with its assignment.
func (d *AgentDispatch) Reconcile(ctx, _ context.Context) []error {
	record, err := d.readRecord(ctx)
	if err != nil {
		return []error{err}
	}
	running, units := record.running, record.units
	var failures []error
	promised := record.promised
	if !record.assigned() { // only here, never at a resume, whose connections may have lasted
		if promised, err = d.lowerPromise(ctx, promised); err != nil {
			failures = append(failures, err)
		}
	}
	d.mutex.Lock()
	d.acquired(promised)
	for _, run := range running {
		switch {
		case run.IsUnits():
			d.takeUnitRun(run) // its held assignments are among units (B123)
		case run.AgentID != nil:
			d.registerRun(run, *run.AgentID)
		}
	}
	d.armFromRecord(running)
	d.takeUnitAssignments(units, running)
	owners := d.ownersLocked()
	d.mutex.Unlock()
	d.hub.Check(owners...) // a revocation while no leader followed the keys (B82)
	return append(failures, d.recoverCopies(ctx)...)
}

// dispatchRecord is what a leading period starts from (B85, B86): the running runs, each with its
// first assignment, and the builds' and units' assignments agents hold.
type dispatchRecord struct {
	running []model.Run
	units   []model.Assignment
	// promised is the record's promised grace, 0 none (B85).
	promised time.Duration
}

// readRecord reads the dispatch's record: the held builds and units before the running runs, so
// the run of every unit read is among them unless it ended meanwhile (a run assigned between the
// two reads would otherwise leave its units without their run, given up "its run ended"). A read
// that fails is ErrRecordUnread: nothing is taken from half a record.
func (d *AgentDispatch) readRecord(ctx context.Context) (dispatchRecord, error) {
	units, err := d.heldUnits(ctx)
	if err != nil {
		return dispatchRecord{}, fmt.Errorf("%w: the held units: %w", ErrRecordUnread, err)
	}
	running, err := d.runningRuns(ctx)
	if err != nil {
		return dispatchRecord{}, fmt.Errorf("%w: the running runs: %w", ErrRecordUnread, err)
	}
	promised, err := d.promisedGrace(ctx)
	if err != nil {
		return dispatchRecord{}, fmt.Errorf("%w: the promised grace: %w", ErrRecordUnread, err)
	}
	return dispatchRecord{running: running, units: units, promised: promised}, nil
}

// runningWithAssignments reads the running runs at the start of a leading period, after giving
// every running agent run its assignment: one a server before 00041 took after the migration (a
// rollback and its roll forward) has none, so no verdict or deadline of it could ever end it.
func (d *AgentDispatch) runningWithAssignments(ctx context.Context) ([]model.Run, error) {
	if _, err := d.runs.AdoptRunningAssignments(ctx); err != nil {
		return nil, err
	}
	return d.runs.InStates(ctx, model.RunStateRunning)
}

// recoverCopies takes up, at the start, the copies of the agents' runs, builds and units that
// ended less than logCompletion ago (B89): they take their last fence's bytes and logEnd until
// their original bound, so a restart in the window leaves no log short. What ended before has its
// copy complete already: its followers get their end. A units run has no copy of its own: its log
// is its writer's, and the record holds its state (B128). A read that fails is ErrRecordUnread: a
// split run merged without the copies would close its log before a part's last bytes (B138).
func (d *AgentDispatch) recoverCopies(ctx context.Context) []error {
	now := time.Now()
	since := now.Add(-logCompletion)
	if d.mender != nil { // what a former leader left short (B163)
		since = now.Add(-takeoverWindow)
		d.mutex.Lock()
		d.ledSince = now
		clear(d.claims)
		clear(d.reached)
		clear(d.decided)
		d.mutex.Unlock()
	}
	// each list on its own; one that cannot be read fails the start, which is tried again: the
	// returning frames of its logs would be refused
	ended, runsError := d.endedSince(ctx, since)
	units, unitsError := d.endedUnitsSince(ctx, since)
	if d.mender != nil {
		d.claimOwed(ctx, recoveredLogs(ended, units))
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.recoverUnitCopiesLocked(units, now)
	d.recoverRunCopiesLocked(ended, now)
	if err := errors.Join(runsError, unitsError); err != nil {
		return []error{fmt.Errorf("%w: the ended logs: %w", ErrRecordUnread, err)}
	}
	return nil
}

// recoverUnitCopiesLocked takes up the copies of the units runs' builds and units that ended; the
// caller holds the mutex.
func (d *AgentDispatch) recoverUnitCopiesLocked(units []model.Assignment, now time.Time) {
	for _, unit := range units {
		if unit.EndedAt == nil || lostItsLog(unit.State, unit.Outcome.Summary) {
			continue
		}
		if unit.LogBytes != nil && d.logSizeLocked(unit.ID, unit.Fence) >= *unit.LogBytes {
			continue
		}
		if remaining := unit.EndedAt.Add(logCompletion).Sub(now); remaining > 0 {
			d.endLogIn(unit.ID, dispatched{agent: unit.Agent, fence: unit.Fence}, unit.Fence, remaining)
		}
	}
}

// recoverRunCopiesLocked takes up the copies of the runs that ended, those of units runs apart:
// their logs are their one writer's (B128). The caller holds the mutex.
func (d *AgentDispatch) recoverRunCopiesLocked(ended []model.Run, now time.Time) {
	for _, run := range ended {
		endedAt := run.FinishedAt
		if endedAt == nil {
			endedAt = run.CancelledAt
		}
		if endedAt == nil || run.AgentID == nil || run.IsUnits() || owesNoLogEnd(run) {
			continue
		}
		if run.Stages.LogBytes != nil && d.copySizeLocked(run.ID) >= *run.Stages.LogBytes {
			continue // the copy has the log its verdict reported: complete
		}
		if remaining := endedAt.Add(logCompletion).Sub(now); remaining > 0 {
			d.endCopyIn(run.ID, dispatched{agent: *run.AgentID, fence: run.Fence()}, remaining)
			d.logs.End(run.ID)
		}
	}
}

// Resumed implements Agents: after a pause the assignments are read again from the record (B81),
// before anything is dispatched. An assignment that ended meanwhile is settled on its agent (the
// resynchronisation reads only the open runs); a run on a connected agent's session that its
// connection does not have (an assignment whose commit's answer was lost) is delivered, unless
// its write is still in flight, which delivers it itself; the verdicts not written yet are tried
// at once.
func (d *AgentDispatch) Resumed(ctx context.Context) []error {
	d.mutex.Lock()
	d.endPeriod()
	// What the period before counted against a run's planning or its image ends with it (B143).
	for position := range d.queue.waiting {
		d.queue.waiting[position].planningTries = planningTries{}
		d.queue.waiting[position].strandedSince = time.Time{}
	}
	for run := range d.unserved { // waited anew from here
		d.disarmUnserved(run)
	}
	for _, offer := range d.offering {
		offer.again = true // the call takes nothing now: its agent is asked again after it
	}
	clear(d.turnedAway) // every agent is offered anew as the queue is dispatched
	clear(d.offeredAnew)
	clear(d.takenAt)
	clear(d.takenMeanwhile) // from here on: what is registered while the record is read stays
	d.mutex.Unlock()
	defer d.beginRead()()
	record, err := d.readRecord(ctx)
	if err != nil {
		return []error{err}
	}
	running, units := record.running, record.units
	d.mutex.Lock()
	d.acquired(record.promised)
	d.setAside()
	for _, unit := range units {
		delete(d.settling, unit.ID)
	}
	d.takeUnitAssignments(units, running)
	d.resumeRuns(running)
	for _, verdict := range d.verdicts {
		signal(verdict.wake)
	}
	d.armFromRecord(running)
	owners := d.ownersLocked()
	d.mutex.Unlock()
	d.hub.Check(owners...) // a revocation while the server was paused (B82)
	failures := append(d.settleEnded(ctx), d.endedUnitRuns(ctx, running)...)
	d.deliverLacking()
	return failures
}

// resumeRuns takes a resume's running runs again; the caller holds the mutex.
func (d *AgentDispatch) resumeRuns(running []model.Run) {
	for _, run := range running {
		if run.IsUnits() {
			d.takeUnitRun(run)
			d.queue.remove(run.ID) // a write whose answer was lost left it waiting
			d.foundWriting(run)
			continue
		}
		if run.AgentID == nil {
			continue
		}
		delete(d.settling, run.ID)
		if d.registerRun(run, *run.AgentID) {
			d.queue.remove(run.ID) // else the record moved past the read: it may wait anew
			d.foundWriting(run)    // its write delivers it, else deliverLacking does
		}
	}
}

// foundWriting notes the run a resume read on the write of its assignment, if one is still in
// flight, and says whether one is: that write delivers it, and does not leave it waiting behind
// itself when its own answer is lost (B139). The caller holds the mutex.
func (d *AgentDispatch) foundWriting(run model.Run) bool {
	written, writing := d.writing[run.ID]
	if writing && run.AgentID != nil && written.agent == *run.AgentID {
		written.found = &run
		d.writing[run.ID] = written
	}
	return writing
}

// settleEnded sends `settled` for each assignment that left running while the server was paused,
// with the run's state from the record. One whose read fails stays in settling and is read again
// with backoff, and at every later resume: its agent's ownership is never forgotten unsettled.
// One retry is armed at most, whatever number of resumes failed, and none after the server's stop.
func (d *AgentDispatch) settleEnded(ctx context.Context) []error {
	d.mutex.Lock()
	pending := maps.Clone(d.settling)
	d.mutex.Unlock()
	var failures []error
	for run, held := range pending {
		period := d.periodSoFar()
		reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		current, end, err := d.readEnd(reading, run)
		cancel()
		if err != nil && !errors.Is(err, model.ErrNotFound) {
			failures = append(failures, err)
			continue
		}
		d.settle(ctx, run, held, endRead{run: current, end: end, period: period})
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if len(d.settling) == 0 {
		d.settlingTries = 0
		return failures
	}
	d.settlingTries++
	serving := d.leadingContext()
	if serving == nil || serving.Err() != nil || d.settleArmed || d.stopped {
		return failures
	}
	d.settleArmed = true
	d.settleStop = d.afterFunc(retryBackoff(d.settlingTries), func() {
		d.mutex.Lock()
		d.settleArmed, d.settleStop = false, nil
		stopped := d.stopped
		d.mutex.Unlock()
		if serving.Err() == nil && !stopped {
			d.settleEnded(serving)
		}
	})
	return failures
}

// endRead is what a read of an assignment that left running answered (readEnd): no run where the
// record has none of it, and nothing to settle. period is periodSoFar from before the read.
type endRead struct {
	run    *model.Run
	end    endMark
	period uint64
}

// settle settles an assignment that left running in a pause, by what its read answered. What it
// forgets on a read not confirmed yet the next resume reads back from the record; only the agent's
// forgetting cannot be taken back, which tell guards.
func (d *AgentDispatch) settle(ctx context.Context, run uuid.UUID, held dispatched, read endRead) {
	d.mutex.Lock()
	if d.settling[run] != held {
		d.mutex.Unlock()
		return // settled meanwhile (Withdraw), or running again
	}
	delete(d.settling, run)
	agent := d.agents[held.agent]
	complete := func() {}
	current := read.run
	ended := current != nil && current.State.Ended()
	// A registration still to come, or made since the resume, does not bring back what the record
	// shows ended.
	d.markEndedMeanwhile(run, read.end)
	if read.end == endedForGood || d.running[run].fence <= held.fence {
		d.drop(run)
	}
	// An old fence's end never touches the copy of a newer one, registered since the read.
	if ended && d.running[run].fence <= held.fence {
		complete = d.endSettledLocked(*current, held)
	}
	d.mutex.Unlock()
	complete()
	if ended && agent != nil {
		d.tellRead(ctx, agent, read.period, settledFrame(run, held.fence, current.State, false), current)
	}
}

// settledLogOf is the log a run read at a resume owes. A build's or unit's reads as a run without
// an agent, which its assignment says (readEnd).
func settledLogOf(current model.Run) (OwedLog, bool) {
	if current.AgentID == nil && current.Assignment != nil {
		return assignmentLogOf(*current.Assignment)
	}
	return runLogOf(current)
}

// endSettledLocked ends the copy of a run the record shows ended, held under held, and answers what
// completes its claim, to be called without the lock. The caller holds the mutex.
func (d *AgentDispatch) endSettledLocked(current model.Run, held dispatched) (complete func()) {
	complete = func() {}
	if current.Fence() > held.fence { // the record is past the fence set aside: no copy of it anew
		d.closeCopyUpTo(current.ID, held.fence)
	} else {
		if log, owed := settledLogOf(current); owed {
			log.Fence = held.fence
			complete = d.owedLocked(log)
		}
		d.endCopyOf(current, held) // as Withdraw's would (B89)
	}
	if !current.IsUnits() { // a units run's log is its one writer's (B128)
		d.logs.End(current.ID) // no change of it comes: B72's followers end with the copy
	}
	return complete
}

// Run implements Agents: the dispatch's writes run on ctx until it ends.
func (d *AgentDispatch) Run(ctx context.Context) error {
	d.mutex.Lock()
	d.ctx = ctx
	revoked := slices.Collect(maps.Keys(d.revoking))
	clear(d.revoking)
	d.mutex.Unlock()
	for _, key := range revoked { // revocations a check found before the dispatch served (B82)
		d.mutex.Lock()
		leading := d.leadingContext()
		d.mutex.Unlock()
		go d.giveUpAll(leading, runEnd{agent: key, summary: model.SummaryAgentRevoked})
	}
	go d.recordReleases(ctx)
	go d.watchStranded(ctx)
	go watchIdle(ctx, d.lookLast)
	d.assign()
	d.confirmAllDrained()
	<-ctx.Done()
	return nil
}

// Stop implements Agents: the server stops, and its deadlines with it; none is armed after.
func (d *AgentDispatch) Stop() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.stopped = true
	for key := range d.graces {
		d.disarmGrace(key)
	}
	for run := range d.backstops {
		d.disarmBackstop(run)
	}
	d.disarmImageWait()
	for run := range d.unserved {
		d.disarmUnserved(run)
	}
	for _, current := range d.copies {
		if current.stop != nil {
			current.stop() // the copy stays open: the process ends
		}
	}
	for _, entry := range d.settles {
		entry.disarm()
	}
	if d.settleStop != nil {
		d.settleStop()
		d.settleArmed, d.settleStop = false, nil
	}
}

// Reconsider gives out what may go out now that a catch-up proved the files of a run (B166): what
// was held back first, then the free slots; a draining agent that held nothing else is told.
func (d *AgentDispatch) Reconsider() {
	d.assign()
	d.confirmAllDrained()
}

// assign gives the waiting runs the free slots, each in its turn (B139) to the agent route names;
// each assignment is written on a goroutine of its own. A run that waits for its image's agents
// keeps its place and holds back none that another agent takes.
func (d *AgentDispatch) assign() {
	d.mutex.Lock()
	serving := d.serving()
	d.mutex.Unlock()
	if !serving {
		return
	}
	// What is held goes out before a free slot is offered: it counts against the slots as sent.
	d.deliverLacking()
	d.mutex.Lock()
	if !d.serving() || d.holding {
		d.mutex.Unlock()
		return
	}
	d.watchUnserved()
	clear(d.offeredAnew) // every agent is offered: a new chain may begin
	d.offerUnits()       // the units runs' units take an agent's free slots first (B123)
	d.assignWaiting()
	d.mutex.Unlock()
}

// endPeriod ends the leading period (B81): what began in it is not taken up or sent any more.
// With standbys its work ends too, with the context it runs on, and what a failover may have
// taken back of what it learnt is forgotten: nothing begun before a pause acts after the resume,
// which finds in the record what is still due (B162). The caller holds the mutex.
func (d *AgentDispatch) endPeriod() {
	d.period++
	if d.hub == nil || !d.hub.standbys {
		return
	}
	if d.endLeading != nil {
		d.endLeading()
		d.leading, d.endLeading = nil, nil
	}
	for run, written := range d.writing {
		written.found = nil // only what this period reads says that the write landed
		d.writing[run] = written
	}
	clear(d.ended)
	d.forgetDecidedLogs()
	if d.settleStop != nil {
		d.settleStop() // its retry ran on the period's context
		d.settleArmed, d.settleStop = false, nil
	}
	d.forgetEndMarks()
}

// leadingContext is what the work the dispatch starts runs on: Run's, with standbys one that ends
// with the leading period, and an ended one from a pause until the resume takes it up; nil before
// Run. The caller holds the mutex.
func (d *AgentDispatch) leadingContext() context.Context {
	if d.ctx == nil || d.hub == nil || !d.hub.standbys {
		return d.ctx
	}
	if d.leading == nil {
		d.leading, d.endLeading = context.WithCancel(d.ctx)
	}
	return d.leading
}

// late says whether an answer to work that ran on ctx comes too late to count (B162): with
// standbys, its leading period is over. It is to be thrown away. The agent of key may have said its
// hello before the record held what the answer says, so a server that leads again closes its
// connection once more. The caller holds no mutex.
func (d *AgentDispatch) late(ctx context.Context, key uuid.UUID) bool {
	d.mutex.Lock()
	lapsed, paused := d.standbys() && ctx.Err() != nil, d.paused
	d.mutex.Unlock()
	if lapsed && !paused {
		d.hub.rejoinOne(key)
	}
	return lapsed
}

// serving says whether the dispatch assigns now; the caller holds the mutex.
func (d *AgentDispatch) serving() bool { return d.ctx != nil && !d.paused && d.ctx.Err() == nil }

// owns says whether what began in period is still the dispatch's to take and send: it serves, and
// no resume took over since (B81). The caller holds the mutex.
func (d *AgentDispatch) owns(period uint64) bool { return d.serving() && d.period == period }

// mayGo says whether the queued run may be given now, asked by the share's count and by the
// assignment alike, so that neither has a condition the other lacks: not while the catch-up holds
// it back, which wakes the dispatcher once it may be, nor before its retry's time, which is armed
// here. The caller holds the mutex.
func (d *AgentDispatch) mayGo(run *waitingRun) bool {
	if d.assignable != nil && !d.assignable(run.run, run.split) {
		return false
	}
	if time.Now().Before(run.notBefore) {
		d.retryLater()
		return false
	}
	return true
}

// assignWaiting gives the waiting runs the free slots; the caller holds the mutex.
func (d *AgentDispatch) assignWaiting() { d.assignGranted(nil) }

// assignGranted is assignWaiting that takes of each project at most the runs granted holds, any
// number when granted is nil; it answers how many it took. The caller holds the mutex.
func (d *AgentDispatch) assignGranted(granted map[uuid.UUID]int) (taken int) {
	if !d.serving() || d.holding || len(d.queue.waiting) == 0 {
		return 0
	}
	var earliest time.Time
	routes := d.imageRoutes() // one for the walk: a report that comes during it assigns anew
	executing := d.executingByProject()
	d.queue.yielding = d.yieldingByProject()
	// chosen is the agent the walk found for a run it asked about, which the run is given to
	chosen := map[uuid.UUID]*dispatchedAgent{}
	routed := func(run *waitingRun) bool {
		if run.yields && d.idle == nil || granted != nil && granted[run.project] <= 0 || !d.mayGo(run) {
			return false
		}
		agent, until := d.route(run, routes)
		chosen[run.run] = agent
		if agent == nil {
			waitsFor(run, until, &earliest)
		}
		return agent != nil
	}
	for d.anyTakes() {
		next, found := d.queue.next(executing, routed)
		if !found {
			break
		}
		agent := chosen[next.run]
		next.last = d.warm.last(next.affinity)
		next.strandedSince = time.Time{} // should the write fail, its wait starts anew
		agent.pending++
		d.writing[next.run] = next.writtenTo(agent)
		d.inflight[agent.key]++
		go d.write(d.leadingContext(), agent, next, d.period)
		taken++
		if granted != nil {
			granted[next.project]--
		}
	}
	d.armImageWait(earliest)
	return taken
}

// executingByProject counts the runs of each project that execute or are being assigned, a
// build's and unit's assignment each as one, the units a call holds slots for included; the caller holds the mutex.
func (d *AgentDispatch) executingByProject() map[uuid.UUID]int {
	executing := map[uuid.UUID]int{}
	for _, held := range d.running {
		executing[held.project]++
	}
	for project, count := range d.offered {
		executing[project] += count
	}
	for id, written := range d.writing {
		// An assignment a resume found committed is both until its write ends: it counts once. A
		// units run's build is held under its assignment's id, not its run's.
		if written.found != nil && written.found.Assignment != nil {
			id = written.found.Assignment.ID
		}
		if _, running := d.running[id]; !running {
			executing[written.project]++
		}
	}
	return executing
}

// written ends an assignment's write; the caller holds the mutex. It says whether the record
// ended the run meanwhile.
func (d *AgentDispatch) written(agent *dispatchedAgent, run uuid.UUID) (ended bool) {
	agent.pending--
	ended = d.ended[run]
	delete(d.ended, run)
	delete(d.writing, run)
	d.drain(agent.key)
	return ended
}

// write moves the run to running on the agent (one guarded, fenced write) and sends `assign`
// after the commit, on the agent's connection if it is still the current one (else the next
// welcome delivers it); a run the record ended meanwhile is never sent, a run that moved is
// dropped, a failed write waits again. period is the one the run was taken from the waiting ones
// in: in another, nothing is written and it waits again (B81).
func (d *AgentDispatch) write(ctx context.Context, agent *dispatchedAgent, waiting waitingRun, period uint64) {
	defer d.confirmDrained(agent.key) // after the assign's turn to be sent
	we := wideevent.Begin(d.emitter, "run.assign")
	defer we.Emit()
	we.UUID("run.id", waiting.run).UUID("agent.key", agent.key).Int64("agent.generation", agent.generation).
		Bool("assign.waited_for_image", waiting.waitedForImage).
		String("assign.affinity", affinityOutcome(waiting.last, agent.key))
	ctx = wideevent.NewContext(ctx, we)
	defer d.beginRead()() // an end meanwhile is marked: the registration does not take it back
	taken := time.Now()
	writing, release := d.hub.fence(ctx)
	defer release()
	bounded, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	// The fence is taken: only now is it sure whose period writes under it.
	var assigned *model.Run
	err := errOvertaken
	if d.owned(period) {
		assigned, err = d.writeAssignment(bounded, waiting.run, agent, taken)
	}
	if errors.Is(err, model.ErrConflict) {
		// A commit whose answer was lost (a pause, a cut connection) shows as a conflict on the
		// next try: the record says whether the run is this agent's.
		assigned, err = d.assignedBefore(ctx, waiting.run, agent)
	}
	if planningFailed(err) {
		err = d.giveUpPlanning(writing, waiting, period, err)
	}
	result := d.afterWrite(agent, waiting, period, assigned, err)
	d.settleWrite(we, result)
}

// settleWrite reports how a write ended and gives the slot it leaves to the next run.
func (d *AgentDispatch) settleWrite(we *wideevent.Event, result assignResult) {
	outcome, err := result.outcome, result.failure
	counted := outcome
	if outcome == assignFailed && movedMeanwhile(err) {
		counted = assignMoved
	}
	d.metrics.assignments.WithLabelValues(counted).Inc()
	switch {
	case outcome == assignBlocked:
		// the work that came is served now: a walk without a look gives out none of the last
		we.String("assign.outcome", outcome).Success()
		d.assign()
		return
	case outcome == assignFailed && movedMeanwhile(err):
		// The run moved, went, or its source ended it instead of its build: it never waits again,
		// and its slot goes to the next run.
		we.String("assign.outcome", counted).Success()
		d.assign()
		return
	case outcome == assignFailed:
		we.Failure(err)
		if planningFailed(err) {
			d.assign() // a run whose planning fails holds no slot from the runs behind it
		}
		return
	case outcome == assignSent:
		we.Int64("run.fence", result.fence).Int64("assign.seq", result.seq)
	}
	we.String("assign.outcome", outcome).Success()
	d.assign()
}

// waitsFor marks a run the walk found no agent for and brings earliest forward to until, when its
// image wait ends. One that goes last and may not be taken now has waited for no image.
func waitsFor(run *waitingRun, until time.Time, earliest *time.Time) {
	run.waitedForImage = run.waitedForImage || !run.yields || !until.IsZero()
	if !until.IsZero() && (earliest.IsZero() || until.Before(*earliest)) {
		*earliest = until
	}
}

// errOvertaken is of a period that is over: a write of it wrote nothing, a read of it does not count.
var errOvertaken = errors.New("another leading period took over")

// The outcomes of an assignment's write.
const (
	assignFailed  = "failed"
	assignEnded   = "ended_meanwhile" // B83: no assign for a run that ended
	assignWelcome = "in_welcome"      // the connection went: its successor's welcome delivers it
	assignSent    = "sent"
	assignResumed = "left_to_resume" // the leadership paused: the resume takes and delivers the build
	assignBlocked = "blocked"        // a run that goes last, other work came meanwhile (B174)
)

// assignResult is how an assignment's write ended: of a run sent the fence and the frame's
// number, of a failed one why.
type assignResult struct {
	outcome    string
	fence, seq int64
	failure    error
}

// afterWrite ends an assignment's write with its result: a failure waits again unless the run
// moved; a run the record ended meanwhile is never sent; else the run is the agent's, and its
// connection gets assign unless the connection went or has it already. assigned and err are what
// the write returned, and a resume may have read the run that the write did not answer.
func (d *AgentDispatch) afterWrite(
	agent *dispatchedAgent, waiting waitingRun, period uint64, assigned *model.Run, err error,
) assignResult {
	var gone error
	if err == nil {
		var standing *model.Run
		if standing, gone = d.lockStanding(runWrite{run: waiting.run, agent: agent, period: period}); standing != nil {
			assigned = standing
		}
	} else {
		d.mutex.Lock()
	}
	found := d.writing[waiting.run].found
	ended := d.written(agent, waiting.run) || gone != nil
	if err != nil && found != nil {
		// The commit landed, its answer did not: waiting again it would hold back itself.
		assigned, err = found, nil
	}
	if d.period != period { // a try of a period before counts nothing against the run
		waiting.planningTries = planningTries{}
	}
	switch {
	case errors.Is(err, model.ErrBlocked):
		// work came meanwhile: the run waits again, unless it ended, for the next look (B174)
		if !ended {
			d.queue.add(waiting)
		}
		d.mutex.Unlock()
		return assignResult{outcome: assignBlocked}
	case err != nil:
		if !movedMeanwhile(err) {
			d.waitAgain(waiting, period, err)
		}
		d.mutex.Unlock()
		return assignResult{outcome: assignFailed, failure: err}
	case ended:
		d.mutex.Unlock()
		return assignResult{outcome: assignEnded}
	}
	d.warm.note(affinityOf(*assigned), agent.key)
	if assigned.IsUnits() { // its build: the run's agent is the one of all its units (B123)
		return d.afterBuild(agent, *assigned)
	}
	if !d.registerRun(*assigned, agent.key) {
		d.mutex.Unlock()
		return assignResult{outcome: assignEnded}
	}
	seq, sent, _ := d.sendHeld(agent, assigned.ID)
	if !sent {
		paused := d.paused
		d.mutex.Unlock()
		if paused {
			return assignResult{outcome: assignResumed}
		}
		return assignResult{outcome: assignWelcome}
	}
	return assignResult{outcome: assignSent, fence: assigned.Fence(), seq: seq}
}

// waitAgain puts a run whose write failed back into the queue, to be tried again after a pause; the
// caller holds the mutex.
func (d *AgentDispatch) waitAgain(waiting waitingRun, period uint64, err error) {
	if planningFailed(err) && d.period == period {
		waiting.planningFailedAt(time.Now())
	}
	d.queue.add(waiting)
	d.retryLater()
}

// afterBuild takes a units run's build just written and sends it; the caller holds the mutex,
// which it releases. While paused it is only taken: the pause's end delivers it.
func (d *AgentDispatch) afterBuild(agent *dispatchedAgent, run model.Run) assignResult {
	d.takeBuild(run)
	if d.paused {
		d.mutex.Unlock()
		return assignResult{outcome: assignResumed}
	}
	fence := run.Fence()
	seq, sent, err := d.sendHeld(agent, run.Assignment.ID)
	if !sent {
		d.mutex.Unlock()
		return assignResult{outcome: assignWelcome}
	}
	if err != nil {
		return assignResult{outcome: assignFailed, failure: err}
	}
	return assignResult{outcome: assignSent, fence: fence, seq: seq}
}

// runWrite is a run's assignment written to an agent in a leading period.
type runWrite struct {
	run    uuid.UUID
	agent  *dispatchedAgent
	period uint64
}

// lockStanding takes the mutex to register what a write committed. Once another leading period
// began than the write's, only what the record shows running on the agent's session, read since,
// is registered, for what ended in the pause told the dispatch nothing: ErrRunEnded otherwise. It
// answers that row, which takes the place of the write's answer, nil while the write's period
// stands. A read that fails is tried again. The caller holds no mutex and holds it on return.
func (d *AgentDispatch) lockStanding(write runWrite) (standing *model.Run, err error) {
	d.mutex.Lock()
	for period := write.period; period != d.period; {
		period = d.period
		ctx := d.leadingContext()
		d.mutex.Unlock()
		standing, err = d.stillAssigned(ctx, write)
		d.mutex.Lock()
		if err != nil {
			return nil, err
		}
	}
	return standing, nil
}

func (d *AgentDispatch) stillAssigned(ctx context.Context, write runWrite) (standing *model.Run, err error) {
	if write.agent == nil {
		return nil, ErrRunEnded // nothing to send it to: the resume took what the record holds
	}
	_, err = retry(ctx, func() error {
		standing, err = d.assignedBefore(ctx, write.run, write.agent)
		return err
	}, movedMeanwhile)
	if movedMeanwhile(err) {
		return nil, fmt.Errorf("%w: %w", ErrRunEnded, err)
	}
	return standing, err
}

// movedMeanwhile says whether an assignment's write failed because its run is no longer queued:
// it moved, went, or the units source ended it instead of its build. Such a run never waits again.
func movedMeanwhile(err error) bool {
	return errors.Is(err, model.ErrConflict) || errors.Is(err, model.ErrNotFound) || errors.Is(err, ErrRunEnded)
}

// assignedBefore answers the run if the record shows it running on the agent's session, as an
// assignment whose answer was lost left it; model.ErrConflict otherwise.
func (d *AgentDispatch) assignedBefore(ctx context.Context, id uuid.UUID, agent *dispatchedAgent) (*model.Run, error) {
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	run, err := d.readRun(reading, id)
	switch {
	case err != nil:
		return nil, err
	case run.State == model.RunStateRunning && run.AgentID != nil && *run.AgentID == agent.key &&
		run.TakenBy(agent.session) && (!run.IsUnits() || run.Assignment.Held()): // an ended build is not to be taken again
		return run, nil
	}
	return nil, model.ErrConflict
}

// sendAssign numbers the run's assign with the agent's next sequence, marks it delivered on the
// connection and sends it; the caller holds the mutex, which sendAssign releases once the frame's
// turn is taken, so the frames go out in the order of the commits.
func (d *AgentDispatch) sendAssign(agent *dispatchedAgent, run model.Run) int64 {
	if !agent.takesProject(run.Project) {
		d.refuse(agent, run.Project, runEnd{run: run.ID, fence: run.Fence()})
		d.mutex.Unlock()
		return 0
	}
	agent.seq++
	frame := d.assignFrame(run, agent.seq, d.copySizeLocked(run.ID))
	agent.assigned = append(agent.assigned, agent.seq)
	agent.delivered[run.ID] = run.Fence()
	agent.sending.Lock()
	d.mutex.Unlock()
	defer agent.sending.Unlock()
	agent.sendLocked(frame)
	return frame.Seq
}

// retryLater arms one retry of the assignment after assignRetry; the caller holds the mutex.
func (d *AgentDispatch) retryLater() {
	if d.retry {
		return
	}
	d.retry = true
	time.AfterFunc(assignRetry, func() {
		d.mutex.Lock()
		d.retry = false
		d.mutex.Unlock()
		d.assign()
	})
}

// reportedDigest is the agent's DigestOf at an assignment: the digest it last reported for the
// image (B91), which the record keeps as the run's manifest; none without a report.
func (d *AgentDispatch) reportedDigest(agent uuid.UUID) DigestOf {
	return func(project uuid.UUID, reference string) string {
		if d.hub == nil { // a dispatch of a test without its hub: no reports
			return ""
		}
		return d.hub.PoolDigest(agent, project, reference)
	}
}

// agentPolicy is the execution policy of the agent's runs (B74), none without a hub (a test's).
func (d *AgentDispatch) agentPolicy(agent uuid.UUID) string {
	if d.hub == nil {
		return ""
	}
	return d.hub.AgentPolicy(agent)
}

// assignedSeconds is the age of a time of the record, which an assign tells where there are
// standbys (B83): there an assignment outlives its leader, and the next one says how old it is.
// Without standbys it is not told, and an agent gives the results the time it always did. It is
// never negative: the database's clock may be ahead of this server's.
func (d *AgentDispatch) assignedSeconds(recorded time.Time) int64 {
	if !d.hub.Standbys() {
		return 0
	}
	return max(0, int64(time.Since(recorded)/time.Second))
}

// assignFrame is the `assign` of a run (B83), with where the leader's copy of its log ends (B89);
// seq 0 for welcome's. A run is an M3 command, its assignment's id the run's (B130). Its manifest
// is the record's (the run's image digest, set at its assignment), which binds the execution to
// it; none: the agent's current digest.
func (d *AgentDispatch) assignFrame(run model.Run, seq, logBytes int64) protocol.Assign {
	frame := protocol.Assign{
		Type: protocol.TypeAssign, Assignment: run.ID, Fence: run.Fence(), Seq: seq, Kind: protocol.KindCommand, Run: run.ID,
		Project: run.ProjectID, ProjectName: run.Project, Commit: run.Commit,
		Tree: run.Tree, Image: run.Image, Command: run.Recipe.Command, Timeout: int64(run.Recipe.Timeout / time.Second),
		Manifest: []protocol.ManifestImage{{Reference: run.Image, Digest: run.ImageDigest}},
		Fixtures: []json.RawMessage{}, LogBytes: logBytes,
	}
	if run.StartedAt != nil {
		frame.AssignedSeconds = d.assignedSeconds(*run.StartedAt)
	}
	if run.Shard.Total != 0 {
		frame.Shard = &run.Shard
	}
	frame.Outputs, frame.Inputs = run.Files.Outputs, run.Files.Inputs
	return frame
}

// heldBack says whether the assign of the assignment id, of run, has to wait: a run a former
// leader left goes to no agent before the catch-up proved its files (B166). The agent hears nothing
// of it, the record keeps it the agent's, and it takes one of its slots; Reconsider sends it. Every
// way an assign goes out asks here: sendHeld and the welcome's redelivery. The caller holds the
// mutex.
func (d *AgentDispatch) heldBack(agent *dispatchedAgent, id uuid.UUID, run model.Run) bool {
	if d.assignable == nil || d.assignable(run.ID, splitOf(run)) {
		delete(agent.withheld, id)
		return false
	}
	if agent.withheld == nil {
		agent.withheld = map[uuid.UUID]bool{}
	}
	agent.withheld[id] = true
	return true
}

// unwithhold frees the slot of an assignment the dispatch holds no more; a draining agent whose
// last held back one this was is looked at again, since nothing else would. The caller holds the
// mutex.
func (d *AgentDispatch) unwithhold(id uuid.UUID) {
	for _, agent := range d.agents {
		if !agent.withheld[id] {
			continue
		}
		delete(agent.withheld, id)
		if len(agent.withheld) == 0 {
			d.confirmDrainedLocked(agent)
		}
	}
}
