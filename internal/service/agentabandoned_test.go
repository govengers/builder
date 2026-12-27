package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// A leader that goes between its welcome and the write of an abandonment leaves nothing behind:
// the agent lists the run until it is settled, so the next leader ends it (B85).
func TestAnAbandonmentOutlastsTheLeaderThatOnlyWelcomedIt(t *testing.T) {
	t.Parallel()
	installation := newInstallation(t)
	former := installation.lead(nil)
	_, key := former.IssueAgentKey(t, "agent-1")
	agent := newRealAgent(t)
	_, commit := project(t, former)
	agent.dial(former, key)
	requestRef(t, former, commit)
	assign := agent.takeAssign()
	agent.awaitStarted()

	installation.abandonBeforeTheWrite(former, agent, key, assign)
	took := time.Now()
	next := installation.lead(nil)
	welcome := agent.dial(next, key)

	require.Empty(t, welcome.Assignments, "an abandoned run is not delivered again")
	endedWith(t, next, assign.Assignment, model.SummaryLostAgent)
	require.Less(t, time.Since(took), 5*time.Second, "the next leader ends the run as it welcomes the agent")
	require.Equal(t, assign.Assignment, agent.takeSettled().Assignment)
	agent.lose()
	require.Empty(t, agent.hello().Abandoned, "settled: no longer listed")
}

// The same for a unit of a units run, which the next leader gives up and the planning offers again,
// to the same agent too (B143).
func TestAnAbandonedUnitOutlastsTheLeaderThatOnlyWelcomedIt(t *testing.T) {
	t.Parallel()
	installation := newInstallation(t)
	plan := &planOf{units: 1, requeues: true}
	former := installation.lead(plan)
	_, key := former.IssueAgentKey(t, "agent-1")
	agent := newRealAgent(t)
	projectID, commit := project(t, former)
	run := requestRef(t, former, commit) // queued as units before any agent could take it as a command
	_, err := former.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	agent.dial(former, key)
	agent.holdsImage(projectID)
	build := agent.takeAssign()
	require.Equal(t, protocol.KindBuild, build.Kind)
	unit := agent.takeAssign()
	require.Equal(t, protocol.KindUnit, unit.Kind)
	agent.awaitStarted()

	installation.abandonBeforeTheWrite(former, agent, key, unit)
	next := installation.lead(plan)
	welcome := agent.dial(next, key)

	for _, delivered := range welcome.Assignments {
		require.NotEqual(t, unit.Assignment, delivered.Assignment, "an abandoned unit is not delivered again")
	}
	agent.holdsImage(projectID)
	var settled bool
	var again protocol.Assign
	for !settled || again.Assignment == uuid.Nil {
		data := agent.connection.ReadText()
		frameType, err := protocol.TypeOf(data)
		require.NoError(t, err)
		require.NoError(t, agent.machine.Frame(frameType, data))
		var frame protocol.Assign
		if frameType == protocol.TypeAssign && protocol.Decode(data, &frame) == nil && frame.Kind == protocol.KindUnit {
			again = frame
			require.Equal(t, run, frame.Run)
		}
		settled = settled || frameType == protocol.TypeSettled
	}
	agent.awaitStarted() // the unit runs again on the agent that abandoned it
	require.Equal(t, unit.Assignment, again.Assignment, "the same assignment, taken again")
	require.Greater(t, again.Fence, unit.Fence)
	require.True(t, slices.ContainsFunc(plan.decisions(), func(decided model.Assignment) bool {
		return decided.ID == unit.Assignment && decided.State != model.AssignmentStateFinished
	}), "the former assignment was decided as given up")
}

// A pair listed twice while its end's write waits is ended once; the second write finds nothing
// to do (B85).
func TestAnAbandonmentListedTwiceIsWrittenOnce(t *testing.T) {
	t.Parallel()
	installation := newInstallation(t)
	application := installation.lead(nil)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := newRealAgent(t)
	_, commit := project(t, application)
	agent.dial(application, key)
	requestRef(t, application, commit)
	assign := agent.takeAssign()
	agent.awaitStarted()
	holder, locking := installation.holdRun(assign.Run)
	agent.lose()
	agent.machine.Fence()
	require.Empty(t, agent.dial(application, key).Assignments)
	awaitLockWaiter(t, holder)
	agent.lose()

	second := application.DialAgent(t, testapplication.AgentDial{Key: key})
	second.Hello(agent.hello()) // welcomed while the first write still waits: listed a second time
	require.NoError(t, locking.Rollback(t.Context()))

	endedWith(t, application, assign.Run, model.SummaryLostAgent)
	third := welcomedAfterRefusals(t, application, key, agent.hello())
	var settled protocol.Settled
	third.Read(protocol.TypeSettled, &settled)
	require.Equal(t, assign.Assignment, settled.Assignment)
	application.Stop() // every give-up ended and said its event
	require.Len(t, application.Events.Matching("name", "run.give_up"), 2, "a write for each listing")
	require.Len(t, application.Events.Matching("run.give_up_moot", true), 1, "the second finds the run ended")
}

// installation is one database whose server changes, as after a restart or a takeover.
type installation struct {
	t    *testing.T
	url  string
	data string
	id   uuid.UUID
}

func newInstallation(t *testing.T) installation {
	t.Helper()
	return installation{t: t, url: maintained.Database(t), data: t.TempDir(), id: uuid.New()}
}

// lead starts the server that leads the installation now; plan is its units planning, if any.
func (i installation) lead(plan *planOf) *testapplication.Application {
	i.t.Helper()
	afterFunc, _ := deadlines()
	execution := testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc, DataDirectory: i.data}
	if plan != nil {
		execution.AgentUnits = plan
	}
	return testapplication.NewLeading(i.t, testapplication.LeadingOptions{
		URL: i.url, Events: &testapplication.Events{}, Installation: i.id, Execution: execution,
	})
}

// holdRun locks the run's row, so that no write of its end gets through before the rollback.
func (i installation) holdRun(run uuid.UUID) (*pgx.Conn, pgx.Tx) {
	i.t.Helper()
	holder := connect(i.t, i.url)
	locking, err := holder.Begin(i.t.Context())
	require.NoError(i.t, err)
	_, err = locking.Exec(i.t.Context(), "SELECT 1 FROM runs WHERE id = $1 FOR UPDATE", run)
	require.NoError(i.t, err)
	return holder, locking
}

// abandonBeforeTheWrite has the agent fence itself and be welcomed by former, which ends before
// it wrote the abandonment of assign.
func (i installation) abandonBeforeTheWrite(former *testapplication.Application, agent *realAgent, key string, assign protocol.Assign) {
	i.t.Helper()
	holder, locking := i.holdRun(assign.Run)
	agent.lose()
	agent.machine.Fence()
	require.Empty(i.t, agent.dial(former, key).Assignments)
	awaitLockWaiter(i.t, holder)
	agent.lose()
	former.Stop()
	require.NoError(i.t, locking.Rollback(i.t.Context()))
}

// realAgent is the agent's state machine (runs.Machine) behind a fake agent's socket, so that what
// it says in a hello is its own doing. Its executions run until they are stopped.
type realAgent struct {
	t       *testing.T
	machine *runs.Machine
	session uuid.UUID
	started chan struct{}

	mutex      sync.Mutex
	connection *testapplication.FakeAgent // nil while none delivers
	generation int64
}

func newRealAgent(t *testing.T) *realAgent {
	t.Helper()
	agent := &realAgent{t: t, session: uuid.New(), started: make(chan struct{}, 8)}
	machine, err := runs.New(runs.Options{
		Runs: 2, Executor: agent, Store: forgetfulStore{}, Send: agent.send,
		Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
	})
	require.NoError(t, err)
	agent.machine = machine
	t.Cleanup(func() {
		machine.Fence()
		machine.Close()
		machine.Wait()
	})
	return agent
}

// Execute ends a build green at once; anything else runs until ctx ends.
func (a *realAgent) Execute(ctx context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution {
	released := func(context.Context) (runs.Release, error) { return runs.Release{Sandbox: "sandbox"}, nil }
	started(time.Now())
	if assign.Kind == protocol.KindBuild {
		return runs.Execution{Outcome: protocol.Outcome{Verdict: string(model.VerdictGreen), ExitCode: new(int)}, Release: released}
	}
	a.started <- struct{}{}
	<-ctx.Done()
	return runs.Execution{Outcome: protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "stopped"}, Release: released}
}

func (a *realAgent) awaitStarted() {
	a.t.Helper()
	testapplication.Receive(a.t, a.started, testapplication.AwaitDeadline, "the execution's start")
}

func (a *realAgent) send(generation int64, frame any) error {
	a.mutex.Lock()
	defer a.mutex.Unlock()
	if a.connection == nil || a.generation != generation {
		return errors.New("no connection of that generation delivers")
	}
	return a.connection.Connection.WriteJSON(frame)
}

func (a *realAgent) hello() protocol.Hello {
	said := testapplication.NewHello()
	hello := a.machine.Hello(a.session, said.Version, said.Limits)
	hello.Architecture = said.Architecture // the host adds it, not the machine
	return hello
}

// dial connects the machine to application: its hello, the welcome taken, the delivery begun.
func (a *realAgent) dial(application *testapplication.Application, key string) protocol.Welcome {
	a.t.Helper()
	connection := application.DialAgent(a.t, testapplication.AgentDial{Key: key})
	welcome := connection.Hello(a.hello())
	a.mutex.Lock()
	a.connection, a.generation = connection, welcome.Generation
	a.mutex.Unlock()
	a.machine.Welcomed(welcome)
	a.machine.Deliver()
	return welcome
}

// takeAssign reads the leader's next assignment and hands it to the machine.
func (a *realAgent) takeAssign() protocol.Assign {
	a.t.Helper()
	var assign protocol.Assign
	a.connection.Read(protocol.TypeAssign, &assign)
	a.take(protocol.TypeAssign, assign)
	return assign
}

// takeSettled is takeAssign for a settled.
func (a *realAgent) takeSettled() protocol.Settled {
	a.t.Helper()
	var settled protocol.Settled
	a.connection.Read(protocol.TypeSettled, &settled)
	a.take(protocol.TypeSettled, settled)
	return settled
}

func (a *realAgent) take(frameType string, frame any) {
	a.t.Helper()
	data, err := json.Marshal(frame)
	require.NoError(a.t, err)
	require.NoError(a.t, a.machine.Frame(frameType, data))
}

// holdsImage reports the project's image in the agent's pool, which the machine leaves to its host.
func (a *realAgent) holdsImage(project uuid.UUID) {
	a.mutex.Lock() // one writer at a time on the socket
	defer a.mutex.Unlock()
	holdsImage(a.connection, project)
}

// lose ends the connection.
func (a *realAgent) lose() {
	a.t.Helper()
	a.mutex.Lock()
	defer a.mutex.Unlock()
	require.NoError(a.t, a.connection.Connection.Close())
	a.connection = nil
}

// forgetfulStore keeps nothing: the test restarts no agent.
type forgetfulStore struct{}

func (forgetfulStore) WriteOutcome(protocol.Held) error            { return nil }
func (forgetfulStore) RemoveOutcome(runs.Pair) error               { return nil }
func (forgetfulStore) Outcomes() ([]protocol.Held, error)          { return nil, nil }
func (forgetfulStore) WriteUnitResults(protocol.UnitResults) error { return nil }
func (forgetfulStore) WriteReleased(protocol.Released) error       { return nil }
func (forgetfulStore) RemoveReleased(runs.Pair) error              { return nil }
func (forgetfulStore) Releases() ([]protocol.Released, error)      { return nil, nil }
func (forgetfulStore) UnitResults(runs.Pair) (protocol.UnitResults, error) {
	return protocol.UnitResults{}, errors.New("no unit ran")
}
