package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/units"
	"github.com/govengers/builder/pkg/apiclient"
)

// planOf is PR 4's stand-in: a units run's build plans one package, and once its end is decided
// it has units units ready, handed out to the build's agent as slots come (B120, B123).
type planOf struct {
	units int
	// end, when set, ends the run in BuildOf instead of building it, as the planning does with a
	// plan that is no longer the one checked at the queue.
	end func(ctx context.Context, run model.Run) error
	// meanwhile, when set, moves the run after its build was answered, before the build is written.
	meanwhile func(ctx context.Context, run model.Run) error
	// The failures the planning answers next, each once per count: of BuildOf, of AgentLost, and
	// of Next after its units were created (a commit whose answer is lost).
	buildFailures []error
	lostFailures  int
	nextFailures  int
	nexts         int

	mutex     sync.Mutex
	builds    int
	build     uuid.UUID
	run       uuid.UUID
	ready     int
	handed    int
	decided   []model.Assignment
	cancelled []uuid.UUID
	lost      []uuid.UUID
	pinned    []uuid.UUID
}

func environment() model.GoEnvironment { return model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"} }

func (p *planOf) BuildOf(ctx context.Context, run model.Run) (protocol.BuildAssignment, error) {
	p.mutex.Lock()
	p.builds++
	end, meanwhile := p.end, p.meanwhile
	if len(p.buildFailures) > 0 {
		failure := p.buildFailures[0]
		p.buildFailures = p.buildFailures[1:]
		p.mutex.Unlock()
		return protocol.BuildAssignment{}, failure
	}
	p.mutex.Unlock()
	if end != nil {
		if err := end(ctx, run); err != nil {
			return protocol.BuildAssignment{}, err
		}
		return protocol.BuildAssignment{}, service.ErrRunEnded
	}
	if meanwhile != nil {
		if err := meanwhile(ctx, run); err != nil {
			return protocol.BuildAssignment{}, err
		}
	}
	return protocol.BuildAssignment{Plan: units.Plan{Patterns: []string{"./..."}, Candidates: []string{"."}}, Environment: environment()}, nil
}

func (p *planOf) Decided(_ context.Context, ended model.Assignment, _ json.RawMessage) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.decided = append(p.decided, ended)
	if ended.Kind == model.AssignmentKindBuild && ended.State == model.AssignmentStateFinished {
		p.build, p.run, p.ready = ended.ID, ended.Run, p.units
	}
	return nil
}

func (p *planOf) Next(ctx context.Context, _ uuid.UUID, free int, create func(context.Context, service.NewAssignment) (model.Assignment, error)) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.nexts++
	for ; free > 0 && p.handed < p.ready; free-- {
		p.handed++
		_, err := create(ctx, service.NewAssignment{
			Run: p.run, Unit: fmt.Sprintf("example.com/shop/u%d", p.handed), Attempt: 1,
			Payload: protocol.UnitAssignment{
				Build: p.build, Binary: protocol.UnitBinary{Index: p.handed, SHA256: strings.Repeat("a", 64)}, Directory: ".",
				Flags: []string{}, TimeoutSeconds: 60, Environment: environment(),
			},
		})
		if err != nil {
			return err
		}
	}
	if p.nextFailures > 0 && p.handed > 0 {
		p.nextFailures--
		return errors.New("the answer of the commit was lost")
	}
	return nil
}

func (p *planOf) RunCancelled(_ context.Context, run model.Run) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.cancelled = append(p.cancelled, run.ID)
	return nil
}

func (p *planOf) AgentLost(_ context.Context, agent uuid.UUID) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.lostFailures > 0 {
		p.lostFailures--
		return errors.New("the planning is away")
	}
	p.lost = append(p.lost, agent)
	return nil
}

func (p *planOf) PinnedAgents(context.Context) ([]uuid.UUID, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.pinned, nil
}

func (p *planOf) decisions() []model.Assignment {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]model.Assignment(nil), p.decided...)
}

// unitsDeclaration is a units recipe's canonical declaration (B119, B130).
const unitsDeclaration = `{"kind":"go","packages":["./..."],"tags":[],"flags":[],"timeoutSeconds":60,"inputs":{},"uncached":[]}`

// unitsRun is a run queued with units on an agent that has no free slot yet, as PR 4 will queue
// one (a command run's request, its recipe copy then made a units declaration).
func unitsRun(t *testing.T, plan *planOf) (*testapplication.Application, *testapplication.FakeAgent, uuid.UUID) {
	t.Helper()
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	return setup.application, setup.agent, setup.run
}

// unitsRunSetup is a units run queued on a connected agent: the application, the agent, its key
// and the run.
type unitsRunSetup struct {
	application *testapplication.Application
	agent       *testapplication.FakeAgent
	key         string
	run         uuid.UUID
	commit      string
}

// unitsRunWith is unitsRun with the dispatch's deadlines armed by afterFunc and the agent's hello.
func unitsRunWith(t *testing.T, plan *planOf, afterFunc func(time.Duration, func()) func() bool, hello protocol.Hello) unitsRunSetup {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: plan, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 0, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	return unitsRunSetup{application: application, agent: agent, key: key, run: run, commit: commit}
}

// builtWithAUnit runs the units run's build to its end and takes its first unit's assign.
func builtWithAUnit(t *testing.T, agent *testapplication.FakeAgent) (build, unit protocol.Assign) {
	t.Helper()
	agent.Capacity(2, 2, 0)
	agent.Read(protocol.TypeAssign, &build)
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.Capacity(2, 2, build.Seq)
	agent.Read(protocol.TypeAssign, &unit)
	return build, unit
}

// A units run's agent lost past its grace: its unit is given up, decided as given up, and the
// planning hears that the agent is lost, so the run's queued units end with it (B85, PR 4).
func TestALostUnitsAgentIsToldLost(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	plan := &planOf{units: 2}
	agent := unitsRunWith(t, plan, afterFunc, testapplication.NewHello()).agent
	_, unit := builtWithAUnit(t, agent)

	require.NoError(t, agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()

	require.Eventually(t, func() bool {
		plan.mutex.Lock()
		defer plan.mutex.Unlock()
		return len(plan.lost) == 1
	}, 20*time.Second, 20*time.Millisecond)
	require.True(t, slices.ContainsFunc(plan.decisions(), func(decided model.Assignment) bool {
		return decided.ID == unit.Assignment && decided.State == model.AssignmentStateGivenUp
	}), "the unit decided as given up before the agent was told lost")
}

// A unit's assign lost with its connection is delivered again by the welcome of the agent's same
// session, as it was (B86): kind, payload and fence.
func TestAUnitIsDeliveredAgainInTheWelcome(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1}
	hello := testapplication.NewHello()
	setup := unitsRunWith(t, plan, nil, hello)
	application, agent, key := setup.application, setup.agent, setup.key
	build, unit := builtWithAUnit(t, agent)
	require.NoError(t, agent.Connection.Close())

	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	hello.Holding = []json.RawMessage{} // the agent's process lost the assign before it held it
	welcome := again.Hello(hello)

	require.Len(t, welcome.Assignments, 1, "the unit, never the ended build")
	require.Equal(t, unit.Assignment, welcome.Assignments[0].Assignment)
	require.Equal(t, protocol.KindUnit, welcome.Assignments[0].Kind)
	require.Equal(t, unit.Unit, welcome.Assignments[0].Unit)
	require.NotEqual(t, build.Assignment, welcome.Assignments[0].Assignment)
}

// A units run's build goes to the agent with the run's move (B120); once its end is decided, the
// units the planning hands out go to the build's agent (B123), each settled at its end, and the
// build is settled last, once the run ended (the lead's ruling 1).
func TestAUnitsRunsBuildAndUnitsGoToTheBuildsAgent(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 2}
	application, agent, run := unitsRun(t, plan)

	agent.Capacity(2, 2, 0)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	require.Equal(t, protocol.KindBuild, build.Kind)
	require.Equal(t, run, build.Run)
	require.NotEqual(t, run, build.Assignment, "the build has its own id")
	require.Equal(t, []string{"."}, build.Build.Plan.Candidates)
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, run, func(model.Run) bool { return true }).State)

	results, reference, err := protocol.NewUnitResults(build.Assignment, build.Fence, json.RawMessage(`{"report":null}`))
	require.NoError(t, err)
	exit := 0
	agent.Send(results)
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, UnitResults: &reference, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.Capacity(2, 2, build.Seq) // the build's slot is free again
	var first, second protocol.Assign
	agent.Read(protocol.TypeAssign, &first)
	agent.Read(protocol.TypeAssign, &second)
	for _, unit := range []protocol.Assign{first, second} {
		require.Equal(t, protocol.KindUnit, unit.Kind)
		require.Equal(t, run, unit.Run)
		require.Equal(t, build.Assignment, unit.Unit.Build)
		require.Equal(t, int64(60), unit.Timeout)
	}

	for _, unit := range []protocol.Assign{first, second} {
		agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: unit.Assignment, Fence: unit.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
		var settled protocol.Settled
		agent.Read(protocol.TypeSettled, &settled)
		require.Equal(t, unit.Assignment, settled.Assignment, "each unit is settled at its end, never the build before the run")
	}
	require.Len(t, plan.decisions(), 3, "the build and both units decided")
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET state = 'finished', verdict = 'green', finished_at = now() WHERE id = $1", run)
	require.NoError(t, err) // PR 4's verdict

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, build.Assignment, settled.Assignment, "the build is settled last")
}

// A cancelled units run's units on the agent are given up, decided as given up, and its build is
// settled; the planning hears of the cancel in its transaction (B123, PR 4).
func TestACancelledUnitsRunsUnitsAreGivenUp(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1}
	application, agent, run := unitsRun(t, plan)
	agent.Capacity(2, 2, 0)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.Capacity(2, 2, build.Seq)
	var unit protocol.Assign
	agent.Read(protocol.TypeAssign, &unit)

	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: run}, nil)
	require.NoError(t, err)

	settled := map[uuid.UUID]bool{}
	for len(settled) < 2 {
		var frame protocol.Settled
		agent.Read(protocol.TypeSettled, &frame)
		settled[frame.Assignment] = true
	}
	require.True(t, settled[unit.Assignment])
	require.True(t, settled[build.Assignment])
	require.Eventually(t, func() bool {
		decided := plan.decisions()
		return len(decided) == 2 && decided[1].State == model.AssignmentStateGivenUp
	}, 20*time.Second, 20*time.Millisecond, "the unit decided as given up")
	plan.mutex.Lock()
	require.Equal(t, []uuid.UUID{run}, plan.cancelled)
	plan.mutex.Unlock()
}

// A units run the planning ends in BuildOf (its plan no longer the one checked at the queue) gets
// no build, never waits again, and the agent's slot goes to the next run at once (PR 4). The end
// is a move of its own, under a short lock timeout: BuildOf runs before the assign's transaction
// opens, so no row of the run is locked against it.
func TestARunEndedInsteadOfItsBuildYieldsToTheNextRun(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	application := setup.application
	plan.mutex.Lock()
	plan.end = func(ctx context.Context, run model.Run) error {
		return endRun(ctx, application, run.ID, "UPDATE runs SET state = 'finished', verdict = 'errored', finished_at = now() WHERE id = $1 AND state = 'queued'")
	}
	plan.mutex.Unlock()
	assertNextRunTakesTheSlot(t, setup, plan)
	require.Equal(t, model.RunStateFinished, awaitRun(t, application, setup.run, func(model.Run) bool { return true }).State)
}

// A units run cancelled between its build's answer and its write gets no build: the assign's
// guard refuses it, and the slot goes to the next run (B62, B120).
func TestARunCancelledWhileItsBuildIsAnsweredGetsNoBuild(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 1}
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	application := setup.application
	plan.mutex.Lock()
	plan.meanwhile = func(ctx context.Context, run model.Run) error {
		return endRun(ctx, application, run.ID, "UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1 AND state = 'queued'")
	}
	plan.mutex.Unlock()
	assertNextRunTakesTheSlot(t, setup, plan)
	require.Equal(t, model.RunStateCancelled, awaitRun(t, application, setup.run, func(model.Run) bool { return true }).State)
	var builds int
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM assignments WHERE run_id = $1", setup.run).Scan(&builds))
	require.Zero(t, builds, "no build written for the cancelled run")
}

// endRun ends a queued run in a transaction of its own that waits at most 1 s for a lock, as the
// planning's guarded move does.
func endRun(ctx context.Context, application *testapplication.Application, run uuid.UUID, statement string) error {
	transaction, err := application.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = transaction.Rollback(ctx) }()
	if _, err := transaction.Exec(ctx, "SET LOCAL lock_timeout = '1s'"); err != nil {
		return err
	}
	tag, err := transaction.Exec(ctx, statement, run)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("run %s was not queued", run)
	}
	return transaction.Commit(ctx)
}

// assertNextRunTakesTheSlot requests a command run after the units run of setup and frees a slot:
// the command run is assigned at once, and the units run's build was answered exactly once.
func assertNextRunTakesTheSlot(t *testing.T, setup unitsRunSetup, plan *planOf) {
	t.Helper()
	next := requestRef(t, setup.application, setup.commit)
	setup.agent.Capacity(2, 1, 0)
	var assign protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, next, assign.Run, "the next run takes the slot")
	require.Equal(t, protocol.KindCommand, assign.Kind)
	time.Sleep(2 * time.Second) // twice the dispatch's retry of a failed write
	plan.mutex.Lock()
	defer plan.mutex.Unlock()
	require.Equal(t, 1, plan.builds, "the ended run is never tried again")
}
