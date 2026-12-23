package service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// What was decided under an old state is not acted on under a new one (B81, B143).

// A call of the source reserved before a pause asks it nothing and gives its slots back.
func TestAnOfferOfAPeriodThatIsOverAsksNothing(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	dispatch.unitRuns[run.ID] = run
	calls := make(chan struct{}, 4)
	dispatch.source = emptyHanded{calls: calls, resume: func() {}}
	dispatch.offering[agent.key], dispatch.inflight[agent.key] = &unitOffer{}, 1
	agent.runs, agent.free, agent.pending = 1, 1, 1
	reserved := dispatch.period
	dispatch.period++
	dispatch.paused = true

	dispatch.nextUnits(t.Context(), agent, unitSlots{free: 1, projects: map[uuid.UUID]bool{run.ProjectID: true}, period: reserved})

	require.Empty(t, calls)
	require.Zero(t, agent.pending)
	require.Empty(t, dispatch.offering)
}

// A build whose commit is answered after a resume, which may have read before it, is taken and
// sent by its write.
func TestABuildCommittedAcrossAResumeIsSentByItsWrite(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind, build.Payload = model.AssignmentKindBuild, []byte(`{}`)
	run.Assignment = &build
	before := dispatch.period
	dispatch.period++
	build.Session = agent.session
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return &run, nil } // read again: still held

	outcome := dispatch.afterWrite(agent, waitingRun{run: run.ID}, before, &run, nil).outcome

	require.Equal(t, assignSent, outcome)
	require.Contains(t, dispatch.units, build.ID)
	require.Contains(t, dispatch.backstops, build.ID)
}

// A failed try of a period before leaves the waiting run nothing to count against it.
func TestATryOfAPeriodBeforeCountsNothingAgainstItsRun(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	before := dispatch.period
	dispatch.period++

	dispatch.afterWrite(agent, waitingRun{run: uuid.New(), planningTries: planningTries{failingSince: time.Now().Add(-time.Hour)}}, before, nil, &planningError{cause: os.ErrDeadlineExceeded})

	require.Len(t, dispatch.queue.waiting, 1)
	require.Zero(t, dispatch.queue.waiting[0].failingSince)
	require.Zero(t, dispatch.queue.waiting[0].notBefore)
}

// An agent gets no unit of a run whose image it does not hold at exactly the build's digest, and
// none goes anywhere while the run's digest is not known (B143).
func TestAUnitGoesOnlyToAnAgentThatReportedItsImage(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	run.ImageDigest = "sha256:known"
	silent := &dispatchedAgent{key: uuid.New(), delivered: deliveries{}}
	dispatch.agents[silent.key] = silent

	require.NoError(t, dispatch.fitUnit(agent, run))
	require.ErrorIs(t, dispatch.fitUnit(silent, run), ErrAgentUnfit)
	run.ImageDigest = ""
	require.ErrorIs(t, dispatch.fitUnit(agent, run), ErrAgentUnfit, "not known yet")
	run.ImageDigest = "sha256:moved"
	require.ErrorIs(t, dispatch.fitUnit(agent, run), ErrAgentUnfit)
}

// waits are the armed timers of a dispatch whose timers a test runs itself, and what its source's
// ends of runs no agent came for came to: the run's id, or nil where nothing ended.
type waits struct {
	UnitsSource
	armed []func()
	ends  chan uuid.UUID
	// writing runs before the source looks whether the wait still stands, written after it;
	// nothing says the source found nothing to end, failing is its write's fault.
	writing, written func()
	nothing          bool
	failing          error
	run              model.Run
	delays           []time.Duration
	// summary is what the last end that was taken says.
	summary string
}

func (w *waits) Unserved(_ context.Context, run uuid.UUID, still func(model.Run) (string, bool)) error {
	w.writing()
	ended := uuid.Nil
	if w.failing == nil && !w.nothing {
		if summary, unserved := still(w.run); unserved {
			ended, w.summary = run, summary
		}
	}
	w.written()
	w.ends <- ended
	return w.failing
}

// expire runs the newest armed timer: a first deadline with no agent eligible arms the last wait
// and asks for no end.
func (w *waits) expire(t *testing.T) {
	t.Helper()
	require.NotEmpty(t, w.armed)
	before := len(w.armed)
	w.armed[before-1]()
	require.Len(t, w.armed, before+1, "the last wait")
	require.Empty(t, w.ends, "a first deadline ends nothing")
}

// fire runs the newest armed timer and answers what its end came to.
func (w *waits) fire(t *testing.T) uuid.UUID {
	t.Helper()
	require.NotEmpty(t, w.armed)
	w.armed[len(w.armed)-1]()
	select {
	case ended := <-w.ends:
		return ended
	case <-time.After(10 * time.Second):
		t.Fatal("the timer asked for no end")
		return uuid.Nil
	}
}

// waitingDispatch is a dispatch whose timers the test runs, with one units run.
func waitingDispatch(t *testing.T) (*AgentDispatch, *dispatchedAgent, *waits) {
	t.Helper()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	source := &waits{ends: make(chan uuid.UUID, 4), writing: func() {}, written: func() {}}
	dispatch.source = source
	dispatch.afterFunc = func(_ time.Duration, work func()) func() bool {
		source.armed = append(source.armed, work)
		return func() bool { return true }
	}
	run := unitsRunOn(agent)
	run.ImageDigest = "sha256:known"
	dispatch.unitRuns[run.ID], source.run = run, run
	return dispatch, agent, source
}

// comesAndGoes are an agent's connection and its end, each looked at as the dispatch does.
func comesAndGoes(dispatch *AgentDispatch, agent *dispatchedAgent) (comes, goes func()) {
	comes = func() {
		dispatch.mutex.Lock()
		dispatch.agents[agent.key] = agent
		dispatch.mutex.Unlock()
		dispatch.assign()
	}
	goes = func() {
		dispatch.mutex.Lock()
		delete(dispatch.agents, agent.key)
		dispatch.mutex.Unlock()
		dispatch.assign()
	}
	return comes, goes
}

// Waiting for an agent is the run's: it is armed whatever slots are free and though no agent is
// connected, once, and no agent that comes or goes resets it: with none eligible at its first
// deadline and at its last, the run is ended (B143).
func TestARunWaitsForAnAgentWhetherOrNotOneAsks(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	run := source.run
	comes, goes := comesAndGoes(dispatch, agent)

	comes()
	require.Empty(t, source.armed, "a busy agent is eligible")

	goes()
	goes()
	require.Len(t, source.armed, 1, "one wait, though no agent is connected")

	comes()
	source.armed[0]()
	require.Empty(t, source.ends, "an agent is eligible at its first deadline")
	require.Empty(t, dispatch.unserved, "a spent wait stays in no place")
	require.Len(t, source.armed, 1)

	held := heldUnitOf(agent, run.ID)
	dispatch.units[held.ID] = held
	goes()
	require.Len(t, source.armed, 1, "a held unit's agent has its grace")

	delete(dispatch.units, held.ID)
	dispatch.assign()
	require.Len(t, source.armed, 2)
	source.expire(t)
	require.Equal(t, run.ID, source.fire(t), "nobody at either deadline")

	dispatch.assign() // the test's source ended nothing in truth: the run waits on
	require.Len(t, source.armed, 4)
	source.expire(t)
	source.writing = comes // an agent arrives between the timer and the write, and stays
	require.Equal(t, uuid.Nil, source.fire(t))
	require.Len(t, source.armed, 5)
	require.Empty(t, dispatch.unserved)
}

// Codex delta 2, probe 2 (and bcd-2), by the rule: no loss within a wait resets it; an agent there
// at a deadline keeps the run, and its later loss arms a first wait again.
func TestAnAgentThatComesAndGoesResetsNoWait(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	comes, goes := comesAndGoes(dispatch, agent)

	goes()
	for range 2 {
		comes()
		goes()
	}
	require.Len(t, source.armed, 1)
	source.expire(t)
	comes()
	require.Equal(t, uuid.Nil, source.fire(t), "there at the last deadline")
	goes()
	require.Len(t, source.armed, 3)
	source.expire(t)
	for range 2 {
		comes()
		goes()
	}
	require.Equal(t, source.run.ID, source.fire(t))
}

// rev-215 on the rule: the build ended and its digest is not reported yet, and the only agent, busy,
// reconnects once across the first deadline: the run is not ended.
func TestOneShortReconnectEndsNoRun(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	comes, goes := comesAndGoes(dispatch, agent)
	report := func(digest string) {
		dispatch.hub.pool.report(agent.key, protocol.Pool{Projects: []protocol.PoolProject{{Project: source.run.ProjectID, Digests: map[string]string{source.run.Image: digest}}}})
		dispatch.assign()
	}

	report("") // the build's end: the digest is not reported yet
	require.Len(t, source.armed, 1)
	dispatch.hub.pool.forget(agent.key)
	goes()
	source.expire(t)
	comes()
	report("sha256:known")

	require.Equal(t, uuid.Nil, source.fire(t))
	require.Len(t, source.armed, 2, "no wait while it is eligible")
}

// A unit the dispatch takes during the last wait, and finished before its deadline, keeps the run:
// the taking removed the wait, and the agent's loss after it arms a first one.
func TestAUnitTakenRemovesTheWait(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	comes, goes := comesAndGoes(dispatch, agent)
	goes()
	source.expire(t)
	last := source.armed[1]
	unit := heldUnitOf(agent, source.run.ID)

	comes()
	dispatch.mutex.Lock()
	dispatch.takeUnit(unit, dispatch.unitRuns)
	dispatch.mutex.Unlock()
	require.Empty(t, dispatch.unserved)
	dispatch.unitEnded(finishedAt(unit, 1), agent.key, 1)
	goes()

	last()
	require.Empty(t, source.ends, "that wait is no longer the run's")
	require.False(t, dispatch.unserved[source.run.ID].last)
}

// Codex delta 2, probes 1 (and d2-1): whatever an end's write came to, the wait that fired is
// gone, and a run without an eligible agent waits anew: exactly one new timer.
func TestAWaitIsLookedAtOnce(t *testing.T) {
	t.Parallel()
	for name, arrange := range map[string]func(source *waits, comes, goes func()){
		"an agent came before the write's look and went after it": func(source *waits, comes, goes func()) {
			source.writing, source.written = comes, goes
		},
		"the source found nothing to end": func(source *waits, _, _ func()) { source.nothing = true },
		"the write failed":                func(source *waits, _, _ func()) { source.failing = errors.New("the write failed") },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, source := waitingDispatch(t)
			comes, goes := comesAndGoes(dispatch, agent)
			goes()
			source.expire(t)
			arrange(source, comes, goes)

			require.Equal(t, uuid.Nil, source.fire(t))

			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			require.Len(t, source.armed, 3)
			require.Len(t, dispatch.unserved, 1)
			require.False(t, dispatch.unserved[source.run.ID].last, "a first wait again")
		})
	}
}

// Codex delta 2, probe 3: an agent that holds another digest of the image comes and goes: the run
// waits as if it had never been there.
func TestAnAgentOfAnotherDigestLengthensNoWait(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	dispatch.imageWait = time.Hour
	other := &dispatchedAgent{key: uuid.New(), delivered: deliveries{}}
	comes, goes := comesAndGoes(dispatch, other)
	delete(dispatch.agents, agent.key)
	dispatch.assign()
	for range imageWaitLimit + 3 {
		dispatch.hub.pool.report(other.key, protocol.Pool{Projects: []protocol.PoolProject{{Project: source.run.ProjectID, Digests: map[string]string{source.run.Image: "sha256:other"}}}})
		comes()
		dispatch.hub.pool.forget(other.key)
		goes()
	}
	require.Len(t, source.armed, 1)
	source.expire(t)
	require.Equal(t, source.run.ID, source.fire(t))
}

// A pause between the timer and the write ends nothing; the resume arms anew (B81).
func TestAPauseBetweenTheTimerAndTheWriteEndsNoRun(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	recordOf(dispatch, func() []model.Run { return []model.Run{source.run} }, func() []model.Assignment { return nil })
	_, goes := comesAndGoes(dispatch, agent)
	goes()
	source.expire(t)
	source.writing = func() {
		source.writing = func() {}
		dispatch.Pause(true)
	}

	require.Equal(t, uuid.Nil, source.fire(t))
	require.Empty(t, dispatch.Resumed(t.Context()))
	dispatch.Pause(false)

	require.Len(t, source.armed, 3)
	source.expire(t)
	require.Equal(t, source.run.ID, source.fire(t))
}

// Codex delta 2, probes 4 to 6: an agent holds an image exactly as the newest report of its
// connection says. A build, an earlier report and another agent's report are no evidence.
func TestOnlyAnAgentsOwnNewestReportSaysWhatItHolds(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	other := uuid.New()
	run := unitsRunOn(agent)
	run.Image, run.ImageDigest = "example/go:1", ""
	report := func(key uuid.UUID, digest string) {
		dispatch.hub.pool.report(key, protocol.Pool{Projects: []protocol.PoolProject{{Project: run.ProjectID, Digests: map[string]string{run.Image: digest}}}})
	}
	build := heldUnitOf(agent, run.ID)
	build.Kind = model.AssignmentKindBuild
	dispatch.unitRuns[run.ID] = run
	dispatch.units[build.ID], dispatch.running[build.ID] = build, dispatched{agent: agent.key, fence: 1}
	built := run
	built.ImageDigest = "sha256:built"
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
		report(agent.key, "sha256:newer") // probe 5: a report that comes during the read back stays
		return &built, nil
	}
	report(agent.key, "") // probe 4: an agent without a digest of it

	dispatch.unitEnded(finishedAt(build, 1), agent.key, 1)

	require.ErrorIs(t, dispatch.fitUnit(agent, built), ErrAgentUnfit, "a build is no evidence")
	require.Equal(t, "sha256:newer", dispatch.hub.PoolDigest(agent.key, run.ProjectID, run.Image))
	report(agent.key, "sha256:built")
	require.NoError(t, dispatch.fitUnit(agent, built), "its next report brings it")

	report(agent.key, "") // probe 6
	report(other, "sha256:moved")
	report(other, "sha256:built")
	require.ErrorIs(t, dispatch.fitUnit(agent, built), ErrAgentUnfit, "others' reports say nothing about it")
}

// An agent that may take no run's units asks the source nothing.
func TestAnAgentThatFitsNoRunAsksNothing(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	run.ImageDigest = "sha256:other"
	dispatch.unitRuns[run.ID] = run
	dispatch.imageWait = time.Hour
	dispatch.source = emptyHanded{calls: make(chan struct{}, 1), resume: func() {}}
	agent.runs, agent.free = 1, 1

	dispatch.assign()

	require.Empty(t, dispatch.offering)
	require.Zero(t, agent.pending)
}

// A log that cannot be reset stops the unit's hand-over.
func TestALogThatCannotBeResetStopsTheHandOver(t *testing.T) {
	t.Parallel()
	dispatch, _, _ := servingDispatch(t, &recordingConnection{})
	id := uuid.New()
	require.NoError(t, os.MkdirAll(filepath.Join(dispatch.logs.Path(id), "kept"), 0o750))

	require.Error(t, dispatch.resetLog(id))
}

// poolSignal tells the test of each report as receivePool publishes it.
type poolSignal struct {
	*AgentDispatch
	published chan struct{}
}

func (o *poolSignal) PoolChanged() {
	o.published <- struct{}{}
	o.AgentDispatch.PoolChanged()
}

// Codex u2b-w, finding 1: the last deadline asks all agents in one look: while one of them holds
// the image at every moment, no look answers that none does (B143).
func TestARunAlwaysHeldByOneAgentIsNeverUnserved(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	other := &dispatchedAgent{key: uuid.New(), delivered: deliveries{}}
	dispatch.agents[other.key] = other
	hub := dispatch.hub
	hub.current = map[uuid.UUID]*agentLink{agent.key: {policy: "same"}, other.key: {policy: "same"}}
	run := source.run
	run.ProjectID, run.Image, run.ImageDigest = uuid.New(), "example.com/test:v1", "sha256:"+strings.Repeat("a", 64)
	run.ExecutionPolicy = run.Shard.Policy("same")
	dispatch.unitRuns[run.ID] = run
	hub.pool.forget(agent.key)
	dispatch.assign()
	source.expire(t)
	wait := dispatch.unserved[run.ID]
	with, _ := json.Marshal(protocol.Pool{Type: protocol.TypePool, Generation: 1, Projects: []protocol.PoolProject{{Project: run.ProjectID, Digests: map[string]string{run.Image: run.ImageDigest}}}})
	without, _ := json.Marshal(protocol.Pool{Type: protocol.TypePool, Generation: 1, Projects: []protocol.PoolProject{{Project: run.ProjectID, Digests: map[string]string{}}}})
	if err := hub.receivePool(agent.key, 0, with); err != nil {
		t.Fatal(err)
	}
	signal := &poolSignal{dispatch, make(chan struct{}, 2)}
	hub.observer = signal
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		losing, gaining := agent.key, other.key
		ends := make(chan error, 2)
		for {
			select {
			case <-stop:
				return
			default:
			}
			go func(key uuid.UUID) { ends <- hub.receivePool(key, 0, with) }(gaining)
			<-signal.published
			go func(key uuid.UUID) { ends <- hub.receivePool(key, 0, without) }(losing)
			<-signal.published
			for range 2 {
				if err := <-ends; err != nil {
					panic(err)
				}
			}
			losing, gaining = gaining, losing
		}
	}()
	defer func() { close(stop); <-done }()
	for look := 0; look < 1000000; look++ {
		if _, unserved := dispatch.stillUnserved(run, wait, dispatch.period); unserved {
			t.Fatalf("last deadline would end the run at look %d despite continuous coverage", look)
		}
	}
}

// Codex u2b-w, finding 3: a first deadline that fires in a pause arms nothing and asks for no end;
// the resume arms anew (B81).
func TestAFirstDeadlineInAPauseGoesNoFurther(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	_, goes := comesAndGoes(dispatch, agent)
	goes()
	dispatch.Pause(true)
	source.armed[0]()
	require.Len(t, source.armed, 1)
	require.Empty(t, source.ends)
	require.Empty(t, dispatch.unserved)
}
