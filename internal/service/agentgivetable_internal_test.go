package service

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testwait"
)

// given is a dispatch with one agent, the record it reads, and one assignment being given to the
// agent: commit is what the writer's write does to the record, give the writer itself, which calls
// commit at its write and then registers.
type given struct {
	dispatch   *AgentDispatch
	agent      *dispatchedAgent
	connection *recordingConnection

	running []model.Run
	units   []model.Assignment

	id, run uuid.UUID
	fence   int64 // the fence the writer gives
	// committing runs at the write, before its commit; written between its commit and the
	// registration.
	committing func()
	written    func()
	// command says the assignment is a command run's.
	command bool
	// reading runs within a resume, after it read the record.
	reading func()
	// gone says the record shows the assignment ended; givenUp the assignments given up.
	gone    bool
	givenUp []uuid.UUID
}

func newGiven(t *testing.T) *given {
	t.Helper()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	fixture := &given{dispatch: dispatch, agent: agent, connection: connection, committing: func() {}, written: func() {}, reading: func() {}}
	agent.session = uuid.New()
	agent.runs, agent.free = 1, 1
	hub := hubHolding(agent)
	hub.grace, hub.checking, hub.checked = time.Minute, map[uuid.UUID]bool{}, make(chan struct{}, 1)
	hub.current = map[uuid.UUID]*agentLink{agent.key: {scope: model.NewAgentScope(nil, nil)}}
	dispatch.hub = hub
	dispatch.verdictBackoff = func(int) time.Duration { return time.Millisecond }
	dispatch.runningRuns = func(context.Context) ([]model.Run, error) {
		dispatch.mutex.Lock()
		read := append([]model.Run(nil), fixture.running...)
		dispatch.mutex.Unlock()
		fixture.reading()
		return read, nil
	}
	dispatch.heldUnits = func(context.Context) ([]model.Assignment, error) {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return append([]model.Assignment(nil), fixture.units...), nil
	}
	dispatch.readAssignment = func(_ context.Context, id uuid.UUID) (*model.Assignment, error) {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		for _, unit := range fixture.units {
			if unit.ID == id {
				return &unit, nil
			}
		}
		if fixture.gone {
			return &model.Assignment{ID: id, Fence: fixture.fence, State: model.AssignmentStateGivenUp}, nil
		}
		return nil, model.ErrNotFound
	}
	// The record shows a run as the writer left it: a command run by the assignment's id, a units
	// run by its own, while a build's or unit's id is no run's.
	dispatch.readRun = func(_ context.Context, id uuid.UUID) (*model.Run, error) {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		for _, run := range fixture.running {
			if run.ID == id {
				return &run, nil
			}
		}
		if id == fixture.run {
			return &model.Run{ID: id, State: model.RunStateRunning}, nil
		}
		if fixture.gone && id == fixture.id && fixture.command {
			return &model.Run{ID: id, State: model.RunStateCancelled}, nil
		}
		return nil, model.ErrNotFound
	}
	dispatch.giveUpUnit = func(_ context.Context, id uuid.UUID, _ model.GiveUp, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		fixture.givenUp = append(fixture.givenUp, id)
		if fixture.gone { // the commit's answer was lost: the next try conflicts
			return nil, model.ErrConflict
		}
		return &model.Assignment{ID: id, Agent: agent.key, Fence: fixture.fence, State: model.AssignmentStateGivenUp}, nil
	}
	dispatch.giveUpOn = func(context.Context, uuid.UUID, model.GiveUp) (*model.Run, error) {
		return nil, model.ErrConflict
	}
	return fixture
}

func (fixture *given) resume(t *testing.T) {
	fixture.dispatch.Pause(true)
	assert.Empty(t, fixture.dispatch.Resumed(context.Background()))
	fixture.dispatch.Pause(false)
}

func (fixture *given) record(change func()) {
	fixture.dispatch.mutex.Lock()
	defer fixture.dispatch.mutex.Unlock()
	change()
}

// sent are the fences the connection got an assign of id with.
func (fixture *given) sent() []int64 {
	fixture.agent.sending.Lock()
	defer fixture.agent.sending.Unlock()
	var fences []int64
	for _, frame := range fixture.connection.frames {
		if assign, ok := frame.(protocol.Assign); ok && assign.Assignment == fixture.id {
			fences = append(fences, assign.Fence)
		}
	}
	return fences
}

func (fixture *given) commandRun(fence int64) model.Run {
	return model.Run{
		ID: fixture.id, State: model.RunStateRunning, AgentID: &fixture.agent.key, StartedAt: new(time.Now()), Recipe: model.Recipe{Timeout: time.Hour},
		Assignment: &model.Assignment{ID: fixture.id, Run: fixture.id, Kind: model.AssignmentKindCommand, Agent: fixture.agent.key, Session: fixture.agent.session, Fence: fence},
	}
}

func (fixture *given) buildRun(fence int64) model.Run {
	run := unitsRunOn(fixture.agent)
	run.ID, run.ImageDigest = fixture.run, "sha256:known"
	build := heldUnitOf(fixture.agent, fixture.run)
	build.ID, build.Kind, build.Payload, build.Session, build.Fence = fixture.id, model.AssignmentKindBuild, []byte(`{}`), fixture.agent.session, fence
	run.Assignment = &build
	return run
}

// afterItsWrite registers a run's or build's first assignment as write does, around its commit.
func (fixture *given) afterItsWrite(run model.Run) {
	dispatch := fixture.dispatch
	dispatch.mutex.Lock()
	dispatch.writing[run.ID], fixture.agent.pending = dispatched{agent: fixture.agent.key, project: run.ProjectID}, 1
	dispatch.inflight[fixture.agent.key]++
	dispatch.mutex.Unlock()
	defer dispatch.beginRead()()
	fixture.committing()
	fixture.record(func() {
		fixture.running = []model.Run{run}
		if run.IsUnits() {
			fixture.units = []model.Assignment{*run.Assignment}
		}
	})
	period := dispatch.period
	fixture.written()
	dispatch.afterWrite(fixture.agent, waitingRun{run: run.ID}, period, &run, nil)
}

// movedImage gives an assignment the next fence, as the agent's stale does: held at fence 1.
func (fixture *given) movedImage(run model.Run, moved model.Run) {
	dispatch := fixture.dispatch
	dispatch.mutex.Lock()
	if run.IsUnits() {
		dispatch.unitRuns[run.ID] = run
		dispatch.takeUnit(*run.Assignment, dispatch.unitRuns)
		fixture.units = []model.Assignment{*run.Assignment}
	} else {
		dispatch.registerRun(run, fixture.agent.key)
	}
	fixture.running = []model.Run{run}
	fixture.agent.delivered[fixture.id] = 1 // the assign the stale answers
	dispatch.mutex.Unlock()
	dispatch.moveImage = func(context.Context, uuid.UUID, uuid.UUID, int64, map[string]string) (*model.Run, error) {
		fixture.committing()
		fixture.record(func() {
			fixture.running = []model.Run{moved}
			if moved.IsUnits() {
				fixture.units = []model.Assignment{*moved.Assignment}
			}
		})
		fixture.written()
		return &moved, nil
	}
	dispatch.imageMoved(context.Background(), staleRun{agent: fixture.agent.key, run: run.ID}, protocol.Stale{Assignment: fixture.id, Fence: 1})
}

// unitSource hands out one unit, once.
type unitSource struct {
	UnitsSource
	given *given
	next  NewAssignment
	done  bool
}

func (s *unitSource) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Project: s.next.Of.ProjectID, Units: 1}}, nil
}

func (s *unitSource) Next(ctx context.Context, _ uuid.UUID, _ map[uuid.UUID]bool, _ map[uuid.UUID]int, create func(context.Context, NewAssignment) (model.Assignment, error)) error {
	if s.done {
		return nil
	}
	s.done = true
	if _, err := create(ctx, s.next); err != nil {
		return err
	}
	s.given.written()
	return nil
}

// handedOut is one hand-out of the unit, a new one or one taken again.
func (fixture *given) handedOut(retake uuid.UUID) {
	dispatch := fixture.dispatch
	unitsRun := unitsRunOn(fixture.agent)
	unitsRun.ID, unitsRun.ImageDigest = fixture.run, "sha256:known"
	dispatch.mutex.Lock()
	dispatch.unitRuns[fixture.run] = unitsRun
	fixture.running = []model.Run{unitsRun}
	dispatch.mutex.Unlock()
	keep := func(assignment model.Assignment, id uuid.UUID, fence int64) (*model.Assignment, error) {
		assignment.ID, assignment.Fence, assignment.AssignedAt = id, fence, time.Now()
		fixture.committing()
		fixture.record(func() { fixture.units = []model.Assignment{assignment} })
		return &assignment, nil
	}
	dispatch.createAssignment = func(_ context.Context, assignment model.Assignment) (*model.Assignment, error) {
		fixture.id = assignment.ID
		return keep(assignment, assignment.ID, 1)
	}
	dispatch.takeAgain = func(_ context.Context, assignment model.Assignment) (*model.Assignment, error) {
		return keep(assignment, retake, 2)
	}
	dispatch.source = &unitSource{given: fixture, next: NewAssignment{Of: unitsRun, Run: fixture.run, Retake: retake, Payload: protocol.UnitAssignment{TimeoutSeconds: 60}}}
	dispatch.mutex.Lock()
	dispatch.offering[fixture.agent.key] = &unitOffer{}
	fixture.agent.pending, dispatch.inflight[fixture.agent.key] = 1, 1
	period := dispatch.period
	dispatch.mutex.Unlock()
	dispatch.nextUnits(context.Background(), fixture.agent, unitSlots{free: 1, runs: map[uuid.UUID]bool{unitsRun.ID: true}, period: period})
}

// end ends the assignment as the record would: a command run's feed, any other's give-up.
func (fixture *given) end(t *testing.T, command bool) {
	fixture.record(func() { fixture.running, fixture.units = nil, nil })
	if command {
		fixture.dispatch.Withdraw(model.Run{ID: fixture.id, State: model.RunStateCancelled})
		return
	}
	require.True(t, fixture.dispatch.giveUp(context.Background(), runEnd{run: fixture.id, agent: fixture.agent.key, fence: fixture.fence, unit: true}))
}

// assertGiven checks the assignment given: sent once at its fence, held and watched at it; or,
// ended, none of it.
func (fixture *given) assertGiven(t *testing.T, ends bool) {
	t.Helper()
	dispatch := fixture.dispatch
	want := []int64{fixture.fence}
	if ends {
		want = nil
	}
	dispatch.mutex.Lock()
	held, holds := dispatch.running[fixture.id]
	if ends && holds && held.fence < fixture.fence {
		holds = false // the fence before, whose end its own way tells
	}
	_, watched := dispatch.backstops[fixture.id]
	watched = watched && (!ends || holds)
	dispatch.mutex.Unlock()
	var sent []int64
	for _, fence := range fixture.sent() {
		if fence == fixture.fence {
			sent = append(sent, fence)
		}
	}
	assert.Equal(t, want, sent, "sent at the fence given")
	assert.Equal(t, !ends, holds, "held")
	if holds {
		assert.Equal(t, fixture.fence, held.fence)
	}
	assert.Equal(t, !ends, watched, "watched")
}

// Every writer that gives or renews an assignment, at every moment of a resume and of the
// assignment's end: it is sent once, held and watched at the present fence, and not at all once it
// ended (B81, B83).
func TestAGivenAssignmentIsSentOnceAndWatchedAtItsFence(t *testing.T) {
	t.Parallel()
	writers := []struct {
		name    string
		command bool
		fence   int64
		give    func(fixture *given)
	}{
		{"a run", true, 1, func(fixture *given) { fixture.afterItsWrite(fixture.commandRun(1)) }},
		{"a build", false, 1, func(fixture *given) { fixture.afterItsWrite(fixture.buildRun(1)) }},
		{"a run whose image moved", true, 2, func(fixture *given) { fixture.movedImage(fixture.commandRun(1), fixture.commandRun(2)) }},
		{"a build whose image moved", false, 2, func(fixture *given) { fixture.movedImage(fixture.buildRun(1), fixture.buildRun(2)) }},
		{"a unit", false, 1, func(fixture *given) { fixture.handedOut(uuid.Nil) }},
		{"a unit taken again", false, 2, func(fixture *given) { fixture.handedOut(fixture.id) }},
	}
	moments := []struct {
		name  string
		ends  bool
		apply func(t *testing.T, fixture *given, command bool, give func())
	}{
		{"a resume before", false, func(t *testing.T, fixture *given, _ bool, give func()) {
			fixture.resume(t)
			give()
		}},
		{"committed within a resume, after its read", false, func(t *testing.T, fixture *given, _ bool, give func()) {
			started, read, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			fixture.committing = func() {
				fixture.committing = func() {}
				close(started)
				<-read
			}
			go func() {
				defer close(done)
				give()
			}()
			<-started
			fixture.reading = func() {
				fixture.reading = func() {}
				close(read)
				select {
				case <-done:
				case <-time.After(50 * time.Millisecond): //nolint:forbidigo // room for a writer that waits for the pause's end, nothing is asserted
				}
			}
			fixture.resume(t)
			<-done
		}},
		{"a resume between the commit and the registration", false, func(t *testing.T, fixture *given, _ bool, give func()) {
			fixture.written = func() { fixture.resume(t) }
			give()
		}},
		{"a resume after", false, func(t *testing.T, fixture *given, _ bool, give func()) {
			give()
			fixture.resume(t)
		}},
		{"its end before the registration", true, func(t *testing.T, fixture *given, command bool, give func()) {
			fixture.written = func() { fixture.end(t, command) }
			give()
		}},
		{"its end in a pause nobody told of", true, func(t *testing.T, fixture *given, _ bool, give func()) {
			fixture.written = func() {
				fixture.record(func() { fixture.running, fixture.units, fixture.gone = nil, nil, true })
				fixture.resume(t)
			}
			give()
		}},
		{"its end by a give-up whose commit's answer was lost", true, func(t *testing.T, fixture *given, command bool, give func()) {
			fixture.written = func() {
				fixture.record(func() { fixture.running, fixture.units, fixture.gone = nil, nil, true })
				require.True(t, fixture.dispatch.giveUp(context.Background(), runEnd{run: fixture.id, agent: fixture.agent.key, fence: fixture.fence, unit: !command}))
			}
			give()
		}},
		{"a pause between the commit and the send", false, func(t *testing.T, fixture *given, _ bool, give func()) {
			fixture.written = func() { fixture.dispatch.Pause(true) }
			give()
			assert.NotContains(t, fixture.sent(), fixture.fence, "sent while paused")
			fixture.dispatch.Pause(false)
		}},
	}
	for _, writer := range writers {
		for _, moment := range moments {
			t.Run(writer.name+", "+moment.name, func(t *testing.T) {
				t.Parallel()
				fixture := newGiven(t)
				fixture.id, fixture.run, fixture.fence, fixture.command = uuid.New(), uuid.New(), writer.fence, writer.command
				moment.apply(t, fixture, writer.command, func() { writer.give(fixture) })
				fixture.assertGiven(t, moment.ends)
			})
		}
	}
}

// A move committed before a pause and answered within the resume is not taken once the run ended
// in the pause: nothing but the record, read again, says so.
func TestAMoveAnsweredAfterAPauseOfARunEndedInItIsNotTaken(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id, fixture.command = uuid.New(), true
	dispatch := fixture.dispatch
	reading, answered, resumed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	fixture.reading = func() {
		close(reading)
		<-answered
	}
	fixture.written = func() {
		fixture.record(func() { fixture.running, fixture.gone = nil, true })
		go func() {
			defer close(resumed)
			fixture.resume(t)
		}()
		<-reading
	}

	fixture.movedImage(fixture.commandRun(1), fixture.commandRun(2))
	close(answered)
	<-resumed
	dispatch.deliverLacking()

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.NotContains(t, dispatch.running, fixture.id)
	require.NotContains(t, fixture.sent(), int64(2))
}

// A settling takes back what was registered of a run since the resume began, once its read says
// the run ended, and what a write still out answers afterwards does not bring it back.
func TestASettlingDropsWhatWasRegisteredMeanwhileOfAnEndedRun(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id = uuid.New()
	dispatch := fixture.dispatch
	before := dispatched{agent: fixture.agent.key, fence: 1}
	defer dispatch.beginRead()() // a write's, open across the settling
	dispatch.mutex.Lock()
	dispatch.settling[fixture.id] = before
	dispatch.registerRun(fixture.commandRun(2), fixture.agent.key)
	dispatch.mutex.Unlock()

	dispatch.settle(context.Background(), fixture.id, before, endRead{run: &model.Run{ID: fixture.id, State: model.RunStateCancelled}, end: endedForGood})

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.NotContains(t, dispatch.running, fixture.id)
	require.False(t, dispatch.registerRun(fixture.commandRun(2), fixture.agent.key))
}

// A build's first write answered after the build was given again changes nothing: not the build,
// and not the run the dispatch has, whose image moved with it.
func TestALateAnswerForASupersededBuildChangesNothing(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id, fixture.run = uuid.New(), uuid.New()
	later := fixture.buildRun(2)
	later.ImageDigest = "sha256:moved"
	dispatch := fixture.dispatch
	dispatch.mutex.Lock()
	dispatch.takeBuild(later)
	dispatch.mutex.Unlock()

	fixture.afterItsWrite(fixture.buildRun(1))

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	assert.Equal(t, "sha256:moved", dispatch.unitRuns[fixture.run].ImageDigest)
	assert.Equal(t, int64(2), dispatch.running[fixture.id].fence)
}

// A durable requeue has the agents offered again, though the dispatch had not registered the unit
// it took from its agent (B143).
func TestARequeueOfAnUnregisteredUnitIsOfferedAgain(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	run := unitsRunOn(fixture.agent)
	run.ImageDigest = "sha256:known"
	fixture.dispatch.unitRuns[run.ID] = run
	calls := make(chan struct{}, 4)
	fixture.dispatch.source = emptyHanded{calls: calls, resume: func() {}}

	require.True(t, fixture.dispatch.giveUp(context.Background(), runEnd{run: uuid.New(), agent: fixture.agent.key, fence: 1, unit: true}))

	select {
	case <-calls:
	case <-time.After(10 * time.Second):
		t.Fatal("nothing was offered")
	}
}

// A stale's write waits out a pause, but not for an assignment that is not the dispatch's any
// more: its run was cancelled meanwhile.
func TestAStaleWaitingOutAPauseEndsWithItsAssignment(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id = uuid.New()
	dispatch := fixture.dispatch
	dispatch.mutex.Lock()
	dispatch.registerRun(fixture.commandRun(1), fixture.agent.key)
	dispatch.paused = true
	dispatch.mutex.Unlock()
	waited := make(chan struct{}, 1)
	dispatch.verdictBackoff = func(int) time.Duration {
		select {
		case waited <- struct{}{}:
		default:
		}
		return time.Millisecond
	}
	dispatch.moveImage = func(context.Context, uuid.UUID, uuid.UUID, int64, map[string]string) (*model.Run, error) {
		t.Error("written while paused")
		return nil, model.ErrConflict
	}
	done := make(chan struct{})

	go func() {
		defer close(done)
		dispatch.imageMoved(context.Background(), staleRun{agent: fixture.agent.key, run: fixture.id}, protocol.Stale{Assignment: fixture.id, Fence: 1})
	}()
	<-waited
	dispatch.Withdraw(model.Run{ID: fixture.id, State: model.RunStateCancelled})

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the write was tried for ever")
	}
}

// A unit or build whose run ended while its write was out is given up, not dropped: the record
// holds it, and nothing else would end it.
func TestAnAssignmentWhoseRunEndedBeforeItsRegistrationIsGivenUp(t *testing.T) {
	t.Parallel()
	for name, give := range map[string]func(fixture *given){
		"a build":            func(fixture *given) { fixture.afterItsWrite(fixture.buildRun(1)) },
		"a build moved":      func(fixture *given) { fixture.movedImage(fixture.buildRun(1), fixture.buildRun(2)) },
		"a unit":             func(fixture *given) { fixture.handedOut(uuid.Nil) },
		"a unit taken again": func(fixture *given) { fixture.handedOut(fixture.id) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture := newGiven(t)
			fixture.id, fixture.run = uuid.New(), uuid.New()
			dispatch := fixture.dispatch
			dispatch.afterFunc = hostAfterFunc // the give-up is armed to act at once
			fixture.written = func() { dispatch.unitsRunEnded(fixture.run, model.RunStateCancelled) }

			give(fixture)

			require.Eventually(t, func() bool {
				dispatch.mutex.Lock()
				defer dispatch.mutex.Unlock()
				return slices.Contains(fixture.givenUp, fixture.id)
			}, 10*time.Second, 10*time.Millisecond)
			require.NotContains(t, fixture.sent(), int64(2))
		})
	}
}

// What ended before a welcome's read and was not withdrawn yet is not sent on its connection; what
// was registered since the read began is (B81, B83).
func TestAWelcomeSendsNothingItsReadNoLongerShows(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	dispatch := fixture.dispatch
	ended, later := uuid.New(), uuid.New()
	fixture.id = ended
	dispatch.mutex.Lock()
	dispatch.registerRun(fixture.commandRun(1), fixture.agent.key)
	before := dispatch.heldBefore(fixture.agent.key)
	fixture.id = later
	dispatch.registerRun(fixture.commandRun(1), fixture.agent.key)
	dispatch.mutex.Unlock()

	dispatch.mutex.Lock()
	dispatch.welcomeAssignments(fixture.agent, before, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: fixture.agent.session}, heldRecord{}, helloActions{})
	dispatch.mutex.Unlock()
	dispatch.deliverLacking()

	require.Len(t, fixture.sent(), 1, "registered since the read began")
	fixture.id = ended
	require.Empty(t, fixture.sent())
}

// A pause's end sends what is held before it offers slots: it counts against them (B84).
func TestAPausesEndSendsWhatIsHeldBeforeItOffersItsSlot(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fixture := newGiven(t)
		fixture.id, fixture.run = uuid.New(), uuid.New()
		dispatch := fixture.dispatch
		other := unitsRunOn(fixture.agent)
		dispatch.unitRuns[other.ID] = other
		calls := make(chan struct{}, 4)
		dispatch.source = emptyHanded{calls: calls, resume: func() {}}
		build := fixture.buildRun(1)
		dispatch.mutex.Lock()
		dispatch.paused = true
		dispatch.takeBuild(build)
		dispatch.mutex.Unlock()

		dispatch.Pause(false)

		require.Len(t, fixture.sent(), 1)
		// the bubble's time: a loaded host delays no call past the look
		testwait.Never(t, func() bool { return len(calls) > 0 }, time.Minute, time.Second, "its one slot is taken")
	})
}

// A mark goes once no read is open that began before it, though reads overlap without end.
func TestMarksDoNotOutliveTheReadsBeforeThem(t *testing.T) {
	t.Parallel()
	dispatch := newGiven(t).dispatch
	first := dispatch.beginRead()
	old := uuid.New()
	dispatch.learntEnd(old, 1)
	second := dispatch.beginRead()
	young := uuid.New()
	dispatch.learntEnd(young, 1)
	third := dispatch.beginRead()

	first()
	require.NotContains(t, dispatch.endedMeanwhile, old)
	require.Contains(t, dispatch.endedMeanwhile, young, "the second began before it")
	second()
	require.Empty(t, dispatch.endedMeanwhile)
	third()
}

// resumingConnection runs a resume while its first frame goes out.
type resumingConnection struct {
	recordingConnection
	resume func()
}

func (c *resumingConnection) Send(frame any) error {
	if resume := c.resume; resume != nil {
		c.resume = nil
		resume()
	}
	return c.recordingConnection.Send(frame)
}

// A batch's rest is read again once a resume came while one of its units was sent: a unit whose
// run was cancelled in that pause is not taken.
func TestAResumeBetweenTheUnitsOfABatchHasTheRestReadAgain(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	dispatch, agent := fixture.dispatch, fixture.agent
	run := unitsRunOn(agent)
	fixture.id, fixture.run = uuid.New(), run.ID
	batch := []model.Assignment{heldUnitOf(agent, run.ID), heldUnitOf(agent, run.ID)}
	for position := range batch {
		batch[position].Session, batch[position].Payload = agent.session, unitPayload()
	}
	dispatch.unitRuns[run.ID] = run
	fixture.running, fixture.units = []model.Run{run}, batch[:1]
	agent.pending = len(batch)
	connection := &resumingConnection{resume: func() { fixture.resume(t) }}
	agent.connection = connection

	dispatch.takeBatch(context.Background(), &unitSlots{agent: agent, period: dispatch.period}, batch)

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.Contains(t, dispatch.running, batch[0].ID)
	require.NotContains(t, dispatch.running, batch[1].ID)
	require.NotContains(t, dispatch.backstops, batch[1].ID)
	require.Zero(t, agent.pending)
	require.Len(t, connection.frames, 1)
}

// Nothing but a final end of the record refuses a later fence: what a hello, a refused report, or
// a unit given up says refuses its fence and older ones only (B81, B83). One read stays open over
// each, so its mark is kept.
func TestOnlyAFinalEndRefusesALaterFence(t *testing.T) {
	t.Parallel()
	for name, run := range map[string]func(t *testing.T, fixture *given){
		"a hello naming a rejected fence": func(t *testing.T, fixture *given) {
			fixture.register(fixture.commandRun(2))
			fixture.record(func() { fixture.running = []model.Run{fixture.commandRun(2)} })
			_, _, err := fixture.dispatch.settledOfHeld(t.Context(), model.NewAgentScope(nil, nil), fixture.agent.key, []model.HeldRun{{Run: fixture.id, Fence: 1}}, nil)
			require.NoError(t, err)
			fixture.resume(t)
			require.Contains(t, fixture.dispatch.running, fixture.id)
			require.True(t, fixture.register(fixture.commandRun(3)))
		},
		"another agent's report before the registration": func(t *testing.T, fixture *given) {
			fixture.record(func() { fixture.running = []model.Run{fixture.commandRun(1)} })
			verdict := &pendingVerdict{key: uuid.New()}
			finished := protocol.Finished{Assignment: fixture.id, Fence: 1}
			fixture.dispatch.verdictDone(t.Context(), verdictKey{run: fixture.id, agent: verdict.key}, verdict, finished, writtenVerdict{err: model.ErrConflict})
			require.True(t, fixture.register(fixture.commandRun(1)))
		},
		"a give-up refused for an earlier fence": func(t *testing.T, fixture *given) {
			fixture.record(func() { fixture.running = []model.Run{fixture.commandRun(2)} })
			fixture.dispatch.giveUp(t.Context(), runEnd{run: fixture.id, agent: fixture.agent.key, fence: 1})
			require.True(t, fixture.register(fixture.commandRun(2)))
		},
		"a resume that finds a unit given up": func(t *testing.T, fixture *given) {
			dispatch := fixture.dispatch
			unit := heldUnitOf(fixture.agent, fixture.run)
			dispatch.mutex.Lock()
			dispatch.takeUnit(unit, map[uuid.UUID]model.Run{fixture.run: unitsRunOn(fixture.agent)})
			dispatch.mutex.Unlock()
			fixture.id, fixture.gone, fixture.command, fixture.fence = unit.ID, true, false, unit.Fence
			fixture.resume(t)
			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			require.NotContains(t, dispatch.running, unit.ID)
			unit.Fence = 2
			dispatch.takeUnit(unit, map[uuid.UUID]model.Run{fixture.run: unitsRunOn(fixture.agent)})
			require.Contains(t, dispatch.running, unit.ID)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fixture := newGiven(t)
			fixture.id, fixture.run, fixture.command = uuid.New(), uuid.New(), true
			defer fixture.dispatch.beginRead()()
			run(t, fixture)
		})
	}
}

// register registers a command run's assignment, as its write's answer does.
func (fixture *given) register(run model.Run) bool {
	fixture.dispatch.mutex.Lock()
	defer fixture.dispatch.mutex.Unlock()
	return fixture.dispatch.registerRun(run, fixture.agent.key)
}

// A welcome after an image's move and the run's cancel, from an agent that still names the refused
// fence, sends nothing of the run (B83).
func TestAHelloOfARefusedFenceBringsNoCancelledRunBack(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	fixture.id = uuid.New()
	dispatch := fixture.dispatch
	fixture.register(fixture.commandRun(2))
	dispatch.mutex.Lock()
	before := dispatch.heldBefore(fixture.agent.key)
	dispatch.mutex.Unlock()

	dispatch.mutex.Lock()
	dispatch.welcomeAssignments(fixture.agent, before,
		model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: fixture.agent.session, Holding: []model.HeldRun{{Run: fixture.id, Fence: 1}}}, heldRecord{}, helloActions{})
	dispatch.mutex.Unlock()
	dispatch.deliverLacking()

	fixture.fence = 2
	require.NotContains(t, fixture.sent(), int64(2))
}
