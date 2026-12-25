package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// A run the record ends while its assignment is being written is marked, and the write that ends
// after it learns so: its assign is never sent (B83).
func TestARunEndedDuringItsAssignmentsWriteIsNeverSent(t *testing.T) {
	t.Parallel()
	key, run := uuid.New(), uuid.New()
	dispatch := &AgentDispatch{
		agents: map[uuid.UUID]*dispatchedAgent{}, running: map[uuid.UUID]dispatched{}, writing: map[uuid.UUID]dispatched{run: {agent: key}},
		inflight: map[uuid.UUID]int{key: 1}, drained: make(chan struct{}), ended: map[uuid.UUID]bool{}, verdicts: map[verdictKey]*pendingVerdict{}, pendingResults: map[resultsKey]pendingResult{}, settling: map[uuid.UUID]dispatched{}, endedMeanwhile: map[uuid.UUID]int64{}, takenMeanwhile: map[uuid.UUID]bool{},
	}
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: key, pending: 1}
	drained := dispatch.drained

	dispatch.Withdraw(model.Run{ID: run, State: model.RunStateCancelled})
	dispatch.mutex.Lock()
	ended := dispatch.written(agent, run)
	dispatch.mutex.Unlock()

	require.True(t, ended, "the write sends no assign")
	require.Empty(t, dispatch.ended, "the mark goes with the write")
	require.Zero(t, dispatch.inflight[key])
	require.Zero(t, agent.pending)
	select {
	case <-drained: // a welcome that waits for the agent's writes goes on
	default:
		t.Fatal("the end of the write was not announced")
	}
}

// brokenConnection fails every send and records its close.
type brokenConnection struct{ code int }

func (*brokenConnection) Send(any) error             { return errors.New("broken pipe") }
func (c *brokenConnection) Close(code int, _ string) { c.code = code }

// An assign that cannot be sent closes the connection, so the agent dials again and its welcome
// delivers the run (B83).
func TestAnAssignThatCannotBeSentClosesTheConnection(t *testing.T) {
	t.Parallel()
	connection := &brokenConnection{}
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: connection, delivered: deliveries{}, opened: true}
	dispatch := &AgentDispatch{agents: map[uuid.UUID]*dispatchedAgent{agent.key: agent}, logs: newLogs(t)}

	dispatch.mutex.Lock()
	seq := dispatch.sendAssign(agent, model.Run{ID: uuid.New(), Assignment: &model.Assignment{Fence: 1}})

	require.Equal(t, int64(1), seq)
	require.Equal(t, closeInternalError, connection.code)
}

// recordingConnection records the frames sent to it.
type recordingConnection struct{ frames []any }

func (c *recordingConnection) Send(frame any) error { c.frames = append(c.frames, frame); return nil }
func (*recordingConnection) Close(int, string)      {}

// newDispatchOf is a dispatch with one connected agent whose welcome went out.
func newDispatchOf(t *testing.T, connection AgentConnection) (*AgentDispatch, *dispatchedAgent) {
	t.Helper()
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: connection, delivered: deliveries{}, opened: true}
	return &AgentDispatch{
		hub:    &AgentHub{},
		agents: map[uuid.UUID]*dispatchedAgent{agent.key: agent}, running: map[uuid.UUID]dispatched{}, writing: map[uuid.UUID]dispatched{},
		inflight: map[uuid.UUID]int{}, drained: make(chan struct{}), ended: map[uuid.UUID]bool{}, endedMeanwhile: map[uuid.UUID]int64{}, takenMeanwhile: map[uuid.UUID]bool{},
		verdicts: map[verdictKey]*pendingVerdict{}, pendingResults: map[resultsKey]pendingResult{}, settling: map[uuid.UUID]dispatched{}, logs: newLogs(t), copies: map[uuid.UUID]*runCopy{},
		tracks: map[uuid.UUID]*runTrack{}, units: map[uuid.UUID]model.Assignment{}, backstops: map[uuid.UUID]*deadline{},
		graces: map[uuid.UUID]*deadline{}, warm: newAffinityMemory(affinityKeys), unitRuns: map[uuid.UUID]model.Run{}, offering: map[uuid.UUID]*unitOffer{},
		afterFunc: func(time.Duration, func()) func() bool { return func() bool { return true } },
	}, agent
}

// A resume that found an assignment's commit while its write was in flight records the run as the
// agent's but leaves its delivery to the write: the write still sends assign (B81, B83).
func TestAnAssignmentAResumeFoundInFlightIsStillSentByItsWrite(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	run := model.Run{ID: uuid.New(), Assignment: &model.Assignment{Fence: 1}}
	dispatch.writing[run.ID], dispatch.inflight[agent.key], agent.pending = dispatched{agent: agent.key}, 1, 1
	dispatch.running[run.ID] = dispatched{agent: agent.key, fence: 1} // the resume's read of the record

	result := dispatch.afterWrite(agent, waitingRun{run: run.ID}, 0, &run, nil)

	require.Equal(t, assignSent, result.outcome)
	require.Equal(t, int64(1), result.seq)
	require.Len(t, connection.frames, 1)
}

// Frames for a connection wait until its welcome went out, in their order (B82, B83).
func TestNothingIsSentBeforeTheWelcome(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: connection, delivered: deliveries{}}
	first, second := uuid.New(), uuid.New()

	agent.send(protocol.Settled{Type: protocol.TypeSettled, Assignment: first, Fence: 1, State: string(model.RunStateCancelled)})
	agent.send(protocol.Settled{Type: protocol.TypeSettled, Assignment: second, Fence: 1, State: string(model.RunStateFinished)})
	require.Empty(t, connection.frames, "before the welcome")
	agent.open()

	require.Len(t, connection.frames, 2)
	require.Equal(t, first, connection.frames[0].(protocol.Settled).Assignment)
	require.Equal(t, second, connection.frames[1].(protocol.Settled).Assignment)
}

// A report of an older connection of the agent never touches the pending verdict of its newer
// one (B82, B86).
func TestAnOlderConnectionsReportLeavesThePendingVerdict(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.ctx = context.Background()
	run := uuid.New()
	pending := &pendingVerdict{key: agent.key, generation: 2, wake: make(chan struct{}, 1), stop: make(chan struct{})}
	dispatch.verdicts[verdictKey{run: run, agent: agent.key}] = pending

	dispatch.report(agent.key, 1, protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: 1}, nil)

	require.Same(t, pending, dispatch.verdicts[verdictKey{run: run, agent: agent.key}])
	select {
	case <-pending.stop:
		t.Fatal("the newer connection's verdict was stopped")
	default:
	}
}

// An assignment that ended in a pause whose state cannot be read yet stays to be settled, and is
// settled once a read succeeds (B81, B86).
func TestAnAssignmentWhoseEndCannotBeReadYetIsSettledLater(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	dispatch.attemptTimeout = time.Second
	run := uuid.New()
	dispatch.settling[run] = dispatched{agent: agent.key, fence: 1}
	reads := 0
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
		if reads++; reads == 1 {
			return nil, errors.New("the database is away")
		}
		return &model.Run{ID: run, State: model.RunStateCancelled}, nil
	}

	require.Len(t, dispatch.settleEnded(context.Background()), 1)
	require.Contains(t, dispatch.settling, run, "kept to be settled")
	require.Empty(t, connection.frames)

	require.Empty(t, dispatch.settleEnded(context.Background()))
	require.Empty(t, dispatch.settling)
	require.Equal(t, protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: 1, State: "cancelled"}, connection.frames[0])
}

// Failed settlements arm one retry, however many resumes failed, and none once the server stops.
func TestTheSettlementRetryIsOneAndEndsWithTheStop(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.attemptTimeout = time.Second
	dispatch.settling[uuid.New()] = dispatched{agent: agent.key, fence: 1}
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, errors.New("the database is away") }
	var armed []func()
	dispatch.afterFunc = func(_ time.Duration, work func()) func() bool {
		armed = append(armed, work)
		return func() bool { return true }
	}
	serving, stop := context.WithCancel(context.Background())
	dispatch.ctx = serving

	dispatch.settleEnded(serving) // a resume
	dispatch.settleEnded(serving) // another resume, while the retry is armed
	require.Len(t, armed, 1, "one retry chain")
	armed[0]()
	require.Len(t, armed, 2, "the retry fails and arms the next")

	stop()
	armed[1]()
	require.Len(t, armed, 2, "nothing after the stop")
}

// newLogs are the logs of a test's own data directory.
func newLogs(t *testing.T) *runlog.Logs {
	t.Helper()
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	return logs
}

// A revocation a check finds before the dispatch serves is kept until it does, and ends the
// agent's running runs once Run begins (B82).
func TestARevocationBeforeTheDispatchServesEndsTheRunsOnceItServes(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.hub, dispatch.attemptTimeout = &AgentHub{pool: newAgentPool(nil, time.Minute)}, time.Second
	dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
	metrics, err := newDispatchMetrics(prometheus.NewRegistry(), "builder")
	require.NoError(t, err)
	dispatch.metrics = metrics
	dispatch.revoking = map[uuid.UUID]bool{}
	dispatch.graces = map[uuid.UUID]*deadline{agent.key: {stop: func() bool { return true }}}
	run := model.Run{ID: uuid.New(), Assignment: &model.Assignment{Fence: 2}}
	ended := make(chan string, 1)
	dispatch.runningOf = func(_ context.Context, key uuid.UUID) ([]model.Run, error) {
		require.Equal(t, agent.key, key)
		return []model.Run{run}, nil
	}
	dispatch.giveUpOn = func(_ context.Context, id uuid.UUID, end model.GiveUp) (*model.Run, error) {
		require.Equal(t, []any{run.ID, agent.key, run.Fence()}, []any{id, end.Agent, end.Fence})
		ended <- end.Summary
		return &run, nil
	}

	dispatch.Revoked(agent.key)
	require.Empty(t, dispatch.graces, "no grace: the revocation ends the runs")
	serving, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = dispatch.Run(serving) }()

	select {
	case summary := <-ended:
		require.Equal(t, model.SummaryAgentRevoked, summary)
	case <-time.After(10 * time.Second):
		t.Fatal("the kept revocation ended nothing")
	}
}

// A forgotten hello's reconciliation that a newer one superseded never ends the forget's
// treatment, and an ordinary hello of the agent drops a reconciliation that is pending (B85).
func TestASupersededReconciliationClearsNothing(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	cleared := 0
	dispatch.reconciled = func(context.Context, uuid.UUID, uuid.UUID, time.Time) error { cleared++; return nil }
	older, newer := &forgottenHello{runs: map[uuid.UUID]bool{}}, &forgottenHello{runs: map[uuid.UUID]bool{}}
	dispatch.forgetting = map[uuid.UUID]*forgottenHello{agent.key: newer}
	forgottenAt := time.Now()

	dispatch.reconcileForgotten(context.Background(), agent.key, helloActions{session: uuid.New(), forgotten: &forgottenAt}, older)
	require.Zero(t, cleared, "the superseded one stops before its clear")
	require.Same(t, newer, dispatch.forgetting[agent.key])

	dispatch.act(agent.key, 1, helloActions{excluded: map[uuid.UUID]bool{}})
	require.Empty(t, dispatch.forgetting, "an ordinary hello keeps no earlier session's reconciliation")
}

// At the start, the copies of agents' runs that ended less than the completion's bound ago are
// taken up with their original bound; an older one is complete already (B89).
func TestTheStartTakesUpTheCopiesOfRunsThatJustEnded(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	var delays []time.Duration
	dispatch.afterFunc = func(delay time.Duration, _ func()) func() bool {
		delays = append(delays, delay)
		return func() bool { return true }
	}
	recent, old := uuid.New(), uuid.New()
	endedRecently, endedLongAgo := time.Now().Add(-10*time.Second), time.Now().Add(-2*time.Minute)
	reported := uuid.New() // its verdict reported an empty log, which its copy holds
	lost, restarted, revoked, said := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	dispatch.endedUnitsSince = func(context.Context, time.Time) ([]model.Assignment, error) { return nil, nil }
	dispatch.endedSince = func(context.Context, time.Time) ([]model.Run, error) {
		return []model.Run{
			{ID: recent, AgentID: &agent.key, Assignment: &model.Assignment{Fence: 3}, CancelledAt: &endedRecently},
			{ID: old, AgentID: &agent.key, Assignment: &model.Assignment{Fence: 1}, FinishedAt: &endedLongAgo},
			{ID: reported, AgentID: &agent.key, Assignment: &model.Assignment{Fence: 1}, FinishedAt: &endedRecently, Stages: model.Stages{LogBytes: new(int64(0)), Reported: &endedRecently}},
			givenUpRun(lost, agent.key, model.SummaryLostAgent, endedRecently),
			givenUpRun(restarted, agent.key, model.SummaryAgentRestarted, endedRecently),
			givenUpRun(revoked, agent.key, model.SummaryAgentRevoked, endedRecently),
			{ID: said, AgentID: &agent.key, Summary: model.SummaryLostAgent, Assignment: &model.Assignment{Fence: 1, State: model.AssignmentStateFinished}, FinishedAt: &endedRecently},
		}, nil
	}

	require.Empty(t, dispatch.recoverCopies(context.Background()))

	require.Contains(t, dispatch.copies, recent)
	require.NotContains(t, dispatch.copies, old)
	require.NotContains(t, dispatch.copies, reported, "its copy holds what its verdict reported")
	require.NotContains(t, dispatch.copies, lost, "given up: no logEnd is owed")
	require.NotContains(t, dispatch.copies, restarted, "given up: no logEnd is owed")
	require.NotContains(t, dispatch.copies, revoked, "given up: no logEnd is owed")
	require.Contains(t, dispatch.copies, said, "the agent's own verdict of those words: its tail is owed")
	require.True(t, dispatch.copies[recent].ending)
	require.Equal(t, int64(3), dispatch.copies[recent].fence)
	require.Len(t, delays, 2)
	require.InDelta(t, (50 * time.Second).Seconds(), delays[0].Seconds(), 1, "its original bound: 60 s after its end")
}

// A run found ended at a resume has its copy's bound counted from its recorded end: one that ended
// longer ago than the bound arms nothing, a recent one the rest of its bound (B89).
func TestARunFoundEndedKeepsItsBoundFromItsEnd(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.attemptTimeout = time.Second
	var delays []time.Duration
	dispatch.afterFunc = func(delay time.Duration, _ func()) func() bool {
		delays = append(delays, delay)
		return func() bool { return true }
	}
	old, recent := uuid.New(), uuid.New()
	longAgo, lately := time.Now().Add(-2*time.Minute), time.Now().Add(-10*time.Second)
	dispatch.settling[old] = dispatched{agent: agent.key, fence: 1}
	dispatch.settling[recent] = dispatched{agent: agent.key, fence: 1}
	lost, restarted := uuid.New(), uuid.New()
	summaries := map[uuid.UUID]string{lost: model.SummaryLostAgent, restarted: model.SummaryAgentRestarted}
	for id := range summaries {
		dispatch.settling[id] = dispatched{agent: agent.key, fence: 1}
	}
	dispatch.readRun = func(_ context.Context, id uuid.UUID) (*model.Run, error) {
		if summary, found := summaries[id]; found {
			run := givenUpRun(id, agent.key, summary, lately)
			return &run, nil
		}
		if id == old {
			return &model.Run{ID: id, State: model.RunStateCancelled, CancelledAt: &longAgo}, nil
		}
		return &model.Run{ID: id, State: model.RunStateCancelled, CancelledAt: &lately}, nil
	}

	require.Empty(t, dispatch.settleEnded(context.Background()))

	require.NotContains(t, dispatch.copies, old, "its bound passed: complete at once")
	require.Contains(t, dispatch.copies, recent)
	require.NotContains(t, dispatch.copies, lost, "given up: no logEnd is owed")
	require.NotContains(t, dispatch.copies, restarted, "given up: no logEnd is owed")
	require.Len(t, delays, 1)
	require.InDelta(t, (50 * time.Second).Seconds(), delays[0].Seconds(), 1)
}

// givenUpRun is a run the server gave up at ended with summary.
func givenUpRun(id, agent uuid.UUID, summary string, ended time.Time) model.Run {
	return model.Run{
		ID: id, AgentID: &agent, State: model.RunStateFinished, Summary: summary, FinishedAt: &ended,
		Assignment: &model.Assignment{Fence: 1, State: model.AssignmentStateGivenUp},
	}
}

// A held outcome that names unit results is not recorded from the hello: its finished comes again
// with its results (B123); the run is the agent's still, so no welcome delivers it again.
func TestAHeldOutcomeWithResultsWaitsForItsFinished(t *testing.T) {
	t.Parallel()
	session := uuid.New()
	id := uuid.New()
	run := model.Run{ID: id, Assignment: &model.Assignment{ID: id, Fence: 3, Session: session}}
	verdict := &model.AgentVerdict{Fence: 3, Outcome: model.Outcome{Verdict: model.VerdictGreen}}
	actions := reconcileHello(model.AgentConnection{
		Session: uuid.New(), Holding: []model.HeldRun{{Run: run.ID, Fence: 3, Verdict: verdict, ResultsFollow: true}},
	}, []model.Assignment{*run.Assignment})
	require.Empty(t, actions.verdicts)
	require.Empty(t, actions.giveUps, "held by the agent: no restart's end")
	require.True(t, actions.excluded[run.ID])
}

// A connection holds at most maximumPendingResults unitResults without their finished, then breaks
// the protocol (1007); its end drops what it held, another connection's stays (B123).
func TestPendingResultsAreBoundedPerConnectionAndGoWithIt(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	results := func(generation int64) error {
		frame, _, err := protocol.NewUnitResults(uuid.New(), 1, json.RawMessage(`{}`))
		require.NoError(t, err)
		return dispatch.resultsArrived(agent.key, generation, frame)
	}
	for range maximumPendingResults {
		require.NoError(t, results(1))
	}
	require.ErrorIs(t, results(1), protocol.ErrMalformed, "one past the bound")
	require.NoError(t, results(2), "another connection's own bound")

	dispatch.Disconnected(agent.key, 1)
	require.Len(t, dispatch.pendingResults, 1, "the ended connection's results went, the other's stayed")
}

// A finished takes its pending results with it: a later finished of the same pair that names none
// (a resend of a decided pair without units, or the next report) finds nothing left (B123).
func TestAFinishedTakesItsPendingResults(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	assignment := uuid.New()
	results, reference, err := protocol.NewUnitResults(assignment, 1, json.RawMessage(`{"units":1}`))
	require.NoError(t, err)
	require.NoError(t, dispatch.resultsArrived(agent.key, 1, results))
	finished := protocol.Finished{Type: protocol.TypeFinished, Assignment: assignment, Fence: 1, UnitResults: &reference}
	payload, err := dispatch.resultsMatch(agent.key, 1, finished)
	require.NoError(t, err)
	require.JSONEq(t, `{"units":1}`, string(payload), "the payload for the assignment's decision")
	require.Empty(t, dispatch.pendingResults)
	finished.UnitResults = nil
	_, err = dispatch.resultsMatch(agent.key, 1, finished)
	require.NoError(t, err, "nothing pending is left to break the protocol")
}

// A unit's backstop counts its timeout and its sandbox's grace (timeoutSeconds plus 30 s, B123),
// a build's its recipe's timeout and the 15 minutes to store its binaries (B143), each from its
// own assignment, beside B85's margins.
func TestAUnitsBackstopCountsItsTimeoutAndItsSandboxsGrace(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	var delays []time.Duration
	dispatch.afterFunc = func(delay time.Duration, _ func()) func() bool {
		delays = append(delays, delay)
		return func() bool { return true }
	}
	run := model.Run{ID: uuid.New(), Recipe: model.Recipe{Timeout: time.Hour, Units: &model.Units{Timeout: 10 * time.Minute}}}
	assigned := time.Now().Add(-10 * time.Minute) // its bound counts from its assignment, not from the take
	unit := model.Assignment{ID: uuid.New(), Run: run.ID, Kind: model.AssignmentKindUnit, Agent: agent.key, Fence: 1, AssignedAt: assigned}
	build := model.Assignment{ID: uuid.New(), Run: run.ID, Kind: model.AssignmentKindBuild, Agent: agent.key, Fence: 1, AssignedAt: assigned}

	dispatch.mutex.Lock()
	dispatch.takeUnitAssignments([]model.Assignment{unit, build}, []model.Run{run})
	dispatch.mutex.Unlock()

	require.Len(t, delays, 2)
	require.InDelta(t, (15*time.Minute + 10*time.Minute + 30*time.Second + 5*time.Minute - 10*time.Minute).Seconds(), delays[0].Seconds(), 2)
	require.InDelta(t, (15*time.Minute + time.Hour + 15*time.Minute + 5*time.Minute - 10*time.Minute).Seconds(), delays[1].Seconds(), 2)
	require.Equal(t, dispatched{agent: agent.key, fence: 1}, dispatch.running[unit.ID])
	require.Equal(t, unit, dispatch.units[unit.ID])
}

// An assignment that is running and still being written, as a resume leaves one, counts once for
// its project.
func TestAnAssignmentBothRunningAndBeingWrittenCountsOnce(t *testing.T) {
	t.Parallel()
	run, project := uuid.New(), uuid.New()
	dispatch := &AgentDispatch{
		running: map[uuid.UUID]dispatched{run: {project: project}},
		writing: map[uuid.UUID]dispatched{run: {project: project}, uuid.New(): {project: project}},
	}

	require.Equal(t, map[uuid.UUID]int{project: 2}, dispatch.executingByProject())
}

// A units run's build a resume found while it is written is held under the assignment's id and
// written under the run's: it counts once too.
func TestABuildBothHeldAndBeingWrittenCountsOnce(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	build := heldUnitOf(agent, uuid.New())
	run := model.Run{ID: build.Run, ProjectID: uuid.New(), AgentID: &agent.key, Assignment: &build, Recipe: model.Recipe{Units: &model.Units{}}}
	dispatch.writing[run.ID] = dispatched{agent: agent.key, project: run.ProjectID}

	dispatch.resumeRuns([]model.Run{run})
	dispatch.takeUnit(build, map[uuid.UUID]model.Run{run.ID: run})

	require.Equal(t, map[uuid.UUID]int{run.ProjectID: 1}, dispatch.executingByProject())
}

// A resume that found the commit of an assignment still being written tells the write: when that
// ends without its answer, the run is delivered, not queued again behind itself (B139).
func TestAnAssignmentFoundAtAResumeIsDeliveredThoughItsWriteFails(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	run := model.Run{ID: uuid.New(), ProjectID: uuid.New(), AgentID: &agent.key, Assignment: &model.Assignment{Fence: 1}}
	dispatch.writing[run.ID], dispatch.inflight[agent.key], agent.pending = dispatched{agent: agent.key, project: run.ProjectID}, 1, 1

	dispatch.resumeRuns([]model.Run{run})
	require.Empty(t, connection.frames, "left to the write")
	result := dispatch.afterWrite(agent, waitingRun{run: run.ID, project: run.ProjectID}, 0, nil, context.DeadlineExceeded)

	require.Equal(t, assignSent, result.outcome)
	require.Len(t, connection.frames, 1)
	require.Empty(t, dispatch.queue.waiting)
}

// The write whose answer a resume overtook ends as the resume found the record: the run is
// delivered and the fence it carries is the event's (B139).
func TestAWriteThatFailsAfterAResumeFoundItsCommitEndsSent(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	run := model.Run{ID: uuid.New(), ProjectID: uuid.New(), AgentID: &agent.key, Assignment: &model.Assignment{Fence: 1}}
	waiting := waitingRun{run: run.ID, project: run.ProjectID}
	dispatch.writing[run.ID], dispatch.inflight[agent.key], agent.pending = dispatched{agent: agent.key, project: run.ProjectID}, 1, 1
	dispatch.takeRun = func(context.Context, uuid.UUID, AgentTake) (*model.Run, error) {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		dispatch.resumeRuns([]model.Run{run})
		return nil, context.DeadlineExceeded
	}

	dispatch.write(t.Context(), agent, waiting, dispatch.period)

	require.Len(t, connection.frames, 1)
}

// A build whose frame cannot be made fails its assignment with that error, which the write logs.
func TestABuildThatCannotBeSentAnswersWhy(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	build := heldUnitOf(agent, uuid.New())
	build.Kind, build.Payload = model.AssignmentKindBuild, []byte("no payload")
	run := model.Run{ID: build.Run, AgentID: &agent.key, Assignment: &build, Recipe: model.Recipe{Units: &model.Units{}}}
	dispatch.writing[run.ID], dispatch.inflight[agent.key], agent.pending = dispatched{agent: agent.key}, 1, 1

	result := dispatch.afterWrite(agent, waitingRun{run: run.ID}, dispatch.period, &run, nil)

	require.Equal(t, assignFailed, result.outcome)
	require.Error(t, result.failure)
}

// A start that cannot read the runs that just ended takes their copies from no half of the
// record: it fails and is tried again, so no split run is merged before a part's last bytes (B89,
// B138).
func TestAStartWithoutTheEndedRunsIsTriedAgain(t *testing.T) {
	t.Parallel()
	dispatch, _ := newDispatchOf(t, &recordingConnection{})
	dispatch.endedSince = func(context.Context, time.Time) ([]model.Run, error) { return nil, context.DeadlineExceeded }
	dispatch.endedUnitsSince = func(context.Context, time.Time) ([]model.Assignment, error) { return nil, nil }

	err := errors.Join(dispatch.recoverCopies(context.Background())...)

	require.ErrorIs(t, err, ErrRecordUnread)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// Each list of what just ended is taken up on its own, and one that cannot be read fails the
// start, which is tried again: the returning frames of its logs would be refused.
func TestAListOfEndedLogsThatCannotBeReadFailsTheStart(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.afterFunc = func(time.Duration, func()) func() bool { return func() bool { return true } }
	run, ended := uuid.New(), time.Now()
	dispatch.endedSince = func(context.Context, time.Time) ([]model.Run, error) {
		return []model.Run{{ID: run, AgentID: &agent.key, Assignment: &model.Assignment{Fence: 1}, CancelledAt: &ended}}, nil
	}
	dispatch.endedUnitsSince = func(context.Context, time.Time) ([]model.Assignment, error) {
		return nil, context.DeadlineExceeded
	}

	failures := dispatch.recoverCopies(t.Context())

	require.ErrorIs(t, unread(failures), ErrRecordUnread)
	require.Contains(t, dispatch.copies, run)
}
