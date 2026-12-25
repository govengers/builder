package service_test

import (
	"cmp"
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
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// planOf is PR 4's stand-in: a units run's build plans one package, and once its end is decided
// it has units units ready, handed out to the build's agent as slots come (B120, B123).
type planOf struct {
	units int
	// requeues, when set, offers a unit again once it was given up, as the planning does (B143).
	requeues bool
	// end, when set, ends the run in BuildOf instead of building it, as the planning does with a
	// plan that is no longer the one checked at the queue.
	end func(ctx context.Context, run model.Run) error
	// meanwhile, when set, moves the run after its build was answered, before the build is written.
	meanwhile func(ctx context.Context, run model.Run) error
	// The failures the planning answers next, each once per count: of BuildOf, and of Next after
	// its units were created (a commit whose answer is lost).
	buildFailures []error
	nextFailures  int
	nexts         int
	// image is the digest the build ran in, which the run's record has; none: holdsImage's.
	image string
	// unserved, when set, takes the request to end a run no agent can serve.
	unserved func(ctx context.Context, run uuid.UUID, still func(model.Run) (string, bool)) error

	mutex  sync.Mutex
	builds int
	build  uuid.UUID
	run    uuid.UUID
	ready  int
	// of is the run whose build was asked: its units are that run's.
	of        model.Run
	handed    int
	decided   []model.Assignment
	cancelled []uuid.UUID
	// retake is the given-up assignment the unit offered again keeps.
	retake uuid.UUID
}

func environment() model.GoEnvironment { return model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"} }

func (p *planOf) BuildOf(ctx context.Context, run model.Run) (protocol.BuildAssignment, error) {
	p.mutex.Lock()
	p.builds++
	p.of = run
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
	if p.requeues && ended.Kind == model.AssignmentKindUnit && ended.State != model.AssignmentStateFinished {
		p.handed--
		p.retake = ended.ID
	}
	return nil
}

func (p *planOf) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return []model.WaitingUnits{{Project: p.of.ProjectID, Units: p.ready - p.handed}}, nil
}

func (p *planOf) Next(ctx context.Context, _ uuid.UUID, _ map[uuid.UUID]bool, quota map[uuid.UUID]int, create func(context.Context, service.NewAssignment) (model.Assignment, error)) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.nexts++
	asRead := p.of
	asRead.ImageDigest = cmp.Or(p.image, "sha256:"+strings.Repeat("a", 64))
	for free := quota[p.of.ProjectID]; free > 0 && p.handed < p.ready; free-- {
		p.handed++
		_, err := create(ctx, service.NewAssignment{
			Of: asRead, Run: p.run, Unit: fmt.Sprintf("example.com/shop/u%d", p.handed), Attempt: 1, Retake: p.retake,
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
	project     uuid.UUID
}

// unitsRunWith is unitsRun with the dispatch's deadlines armed by afterFunc and the agent's hello.
func unitsRunWith(t *testing.T, plan *planOf, afterFunc func(time.Duration, func()) func() bool, hello protocol.Hello) unitsRunSetup {
	t.Helper()
	return queueUnitsRun(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: plan, AgentAfterFunc: afterFunc}), hello)
}

// queueUnitsRun is unitsRunWith on an application the caller made.
func queueUnitsRun(t *testing.T, application *testapplication.Application, hello protocol.Hello) unitsRunSetup {
	t.Helper()
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	agent.Capacity(2, 0, 0)
	projectID, commit := project(t, application)
	holdsImage(agent, projectID)
	run := requestRef(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	return unitsRunSetup{application: application, agent: agent, key: key, run: run, commit: commit, project: projectID}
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

// A units run's agent lost past its grace: its unit is given up and decided as given up, with
// which the planning queues it again (B85, B143).
func TestALostAgentsUnitIsDecidedAsGivenUp(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	plan := &planOf{units: 2}
	agent := unitsRunWith(t, plan, afterFunc, testapplication.NewHello()).agent
	_, unit := builtWithAUnit(t, agent)

	require.NoError(t, agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()

	require.Eventually(t, func() bool {
		return slices.ContainsFunc(plan.decisions(), func(decided model.Assignment) bool {
			return decided.ID == unit.Assignment && decided.State == model.AssignmentStateGivenUp
		})
	}, 20*time.Second, 20*time.Millisecond)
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
// units the planning hands out go to the agent (B123), the build and each unit settled at its end:
// the binaries are the server's (B144).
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
	var built protocol.Settled
	agent.Read(protocol.TypeSettled, &built)
	require.Equal(t, build.Assignment, built.Assignment, "the build is settled at its end")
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
		require.Equal(t, unit.Assignment, settled.Assignment, "each unit is settled at its end")
	}
	require.Len(t, plan.decisions(), 3, "the build and both units decided")
}

// A cancelled units run's units on the agent are given up, decided as given up, and settled; the
// planning hears of the cancel in its transaction (B123, PR 4).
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

	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Equal(t, unit.Assignment, settled.Assignment)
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
	time.Sleep(5 * time.Second) //nolint:forbidigo // no event says that no retry of a failed write follows: several of its periods
	plan.mutex.Lock()
	defer plan.mutex.Unlock()
	require.Equal(t, 1, plan.builds, "the ended run is never tried again")
}

func (*planOf) RunQueued(context.Context, model.Run) error { return nil }

// holdsImage reports the test project's image as held by the agent, without which no unit goes to
// it.
func holdsImage(agent *testapplication.FakeAgent, project uuid.UUID) {
	holdsImageAt(agent, project, "sha256:"+strings.Repeat("a", 64))
}

// holdsImageAt is holdsImage at the digest, at none where it is empty.
func holdsImageAt(agent *testapplication.FakeAgent, project uuid.UUID, digest string) {
	digests := map[string]string{}
	if digest != "" {
		digests["example.com/sandbox:1"] = digest
	}
	agent.Send(protocol.Pool{Type: protocol.TypePool, Projects: []protocol.PoolProject{{Project: project, Digests: digests}}})
}

func (p *planOf) Unserved(ctx context.Context, run uuid.UUID, still func(model.Run) (string, bool)) error {
	if p.unserved == nil {
		return nil
	}
	return p.unserved(ctx, run, still)
}

// assigns takes the agent's next count assigns and counts them by kind.
func assigns(agent *testapplication.FakeAgent, count int) map[string]int {
	kinds := map[string]int{}
	for range count {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		kinds[assign.Kind]++
	}
	return kinds
}

// builtWithoutASlot is a units run whose build has ended while its agent has no slot free: its
// units wait.
func builtWithoutASlot(t *testing.T, plan *planOf) unitsRunSetup {
	t.Helper()
	setup := unitsRunWith(t, plan, nil, testapplication.NewHello())
	setup.agent.Capacity(4, 4, 0)
	var build protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &build)
	setup.agent.Capacity(4, 0, build.Seq)
	exit := 0
	setup.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	var built protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &built)
	return setup
}

// The free slots go to the waiting units and the queued runs of another project in turns, not to
// the units first (B139).
func TestAnotherProjectsRunsShareTheSlotsWithUnits(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 10}
	setup := builtWithoutASlot(t, plan)
	application := setup.application
	admin := application.Client(t, testapplication.AdminKey)
	created, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "other", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	caller := testapplication.NewCheckout(t)
	caller.Write("other.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(created.ID), commit+":refs/bases/seed")
	for range 2 {
		requested, err := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "other", Recipe: "check", Ref: &commit}, nil)
		require.NoError(t, err)
		application.AwaitIntake(t, requested.ID)
	}
	require.Eventually(t, func() bool {
		_, waiting := application.Execution.Dispatcher.Counts()
		return waiting == 2
	}, 10*time.Second, 5*time.Millisecond)

	setup.agent.Capacity(4, 4, 0)

	require.Equal(t, map[string]int{protocol.KindUnit: 2, protocol.KindCommand: 2}, assigns(setup.agent, 4))
}

// Units count against their project's most runs executing at once: each end lets one more go
// (B139).
func TestAProjectsUnitsStayWithinItsMaximumRunning(t *testing.T) {
	t.Parallel()
	plan := &planOf{units: 5}
	setup := builtWithoutASlot(t, plan)
	limit := 2
	_, err := setup.application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(),
		apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{MaximumRunning: &limit}, nil)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return setup.application.Execution.Dispatcher.LimitOf(setup.project) == limit }, 10*time.Second, 5*time.Millisecond)

	setup.agent.Capacity(4, 4, 0)
	var first, second protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &first)
	setup.agent.Read(protocol.TypeAssign, &second)
	handed := func() int {
		plan.mutex.Lock()
		defer plan.mutex.Unlock()
		return plan.handed
	}
	require.Equal(t, 2, handed())

	exit := 0
	setup.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: first.Assignment, Fence: first.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	setup.agent.Capacity(4, 3, second.Seq)
	var third protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &third)
	require.Equal(t, 3, handed())
}

// A project's limit of one holds whatever offers its units: two slots of one agent, and two agents
// at once (B139).
func TestALimitOfOneHandsOutOneUnit(t *testing.T) {
	t.Parallel()
	for name, agents := range map[string]int{"two slots of one agent": 1, "two agents at once": 2} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			plan := &planOf{units: 4}
			setup := builtWithoutASlot(t, plan)
			application := setup.application
			limit := 1
			_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(),
				apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{MaximumRunning: &limit}, nil)
			require.NoError(t, err)
			require.Eventually(t, func() bool { return application.Execution.Dispatcher.LimitOf(setup.project) == limit }, 10*time.Second, 5*time.Millisecond)
			handed := func() int {
				plan.mutex.Lock()
				defer plan.mutex.Unlock()
				return plan.handed
			}

			if agents == 2 {
				_, key := application.IssueAgentKey(t, "agent-2")
				second := application.DialAgent(t, testapplication.AgentDial{Key: key})
				second.Hello(testapplication.NewHello())
				holdsImage(second, setup.project)
				second.Capacity(2, 2, 0)
				second.AwaitTaken()
			}
			setup.agent.Capacity(4, 2, 0)
			setup.agent.AwaitTaken() // every slot was offered

			require.Eventually(t, func() bool { return handed() > 0 && application.Execution.Dispatcher.OffersInFlight() == 0 },
				testapplication.AwaitDeadline, 5*time.Millisecond)
			require.Equal(t, limit, handed())
		})
	}
}
