package service_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// connectRestrictedAgent dials an agent of a new key that takes only the projects.
func connectRestrictedAgent(t *testing.T, application *testapplication.Application, name string, projects ...string) *answerAgent {
	t.Helper()
	keyID, key := application.IssueAgentKey(t, name)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	hello := testapplication.NewHello()
	hello.Projects = projects
	welcome := agent.Hello(hello)
	return &answerAgent{FakeAgent: agent, key: keyID, keyOf: key, hello: hello, welcome: welcome}
}

// restriction is a source of what a connection takes less than every project: the agent's own
// PROJECTS (B158), or the list its key is bound to (B175). The cases of B158 run with both.
type restriction struct {
	name string
	// restrict lets the agent of the key named name take project alone, from its next hello on.
	restrict func(t *testing.T, application *testapplication.Application, name string, hello *protocol.Hello, project string)
}

func restrictions() []restriction {
	return []restriction{
		{name: "PROJECTS", restrict: func(_ *testing.T, _ *testapplication.Application, _ string, hello *protocol.Hello, project string) {
			hello.Projects = model.AgentProjects{project}
		}},
		{name: "the key", restrict: func(t *testing.T, application *testapplication.Application, name string, _ *protocol.Hello, project string) {
			t.Helper()
			ensureProject(t, application, project)
			bindKey(t, application, name, project)
		}},
	}
}

// ensureProject creates the project unless there is one of the name: a key is bound to projects
// that exist only.
func ensureProject(t *testing.T, application *testapplication.Application, name string) {
	t.Helper()
	admin := application.Client(t, testapplication.AdminKey)
	projects, err := admin.GetProjects(t.Context(), apiclient.ProjectsListQuery{})
	require.NoError(t, err)
	if !slices.ContainsFunc(projects.Items, func(project api.ProjectItem) bool { return project.Name == name }) {
		secondProject(t, application)
	}
}

// bindKey binds the key named name to the projects, to every one without a project.
func bindKey(t *testing.T, application *testapplication.Application, name string, projects ...string) {
	t.Helper()
	admin := application.Client(t, testapplication.AdminKey)
	keys, err := admin.GetKeys(t.Context())
	require.NoError(t, err)
	index := slices.IndexFunc(keys.Items, func(key api.KeyItem) bool { return key.Name == name })
	require.GreaterOrEqual(t, index, 0, "no key %s", name)
	_, err = admin.SetKeyProjects(t.Context(), apiclient.SetKeyProjectsParameters{ID: keys.Items[index].ID},
		api.SetKeyProjectsRequest{Projects: projects, EveryProject: len(projects) == 0}, nil)
	require.NoError(t, err)
}

// A restricted agent is welcomed with the targets of its projects alone, gets their runs, and no
// other project's run, however long that one waited and however free the agent is.
func TestARestrictedAgentGetsItsProjectsAlone(t *testing.T) {
	t.Parallel()
	application := routed(t, 200*time.Millisecond)
	_, commit := project(t, application)
	_, requestOther := secondProject(t, application)
	awaitTargets(t, application, 2)

	agent := connectRestrictedAgent(t, application, "agent-1", "other", "missing")
	require.Len(t, agent.welcome.PoolTargets, 1)
	require.Equal(t, "other", agent.welcome.PoolTargets[0].ProjectName)
	agent.Capacity(4, 4, 0)

	foreign := requestRef(t, application, commit)
	require.Eventually(t, func() bool {
		_, waiting := application.Execution.Dispatcher.Counts()
		return waiting == 1
	}, testapplication.AwaitDeadline, 5*time.Millisecond)
	time.Sleep(time.Second) //nolint:forbidigo // past the image wait, which has to pass; a later look is as good
	own := requestOther()
	require.Equal(t, "other", agent.assigned(t, own).ProjectName)
	_, waiting := application.Execution.Dispatcher.Counts()
	require.Equal(t, 1, waiting, "the walk that took the own run passed the foreign one over")
	requireQueued(t, application, foreign)

	listed, err := application.Client(t, testapplication.AdminKey).GetAgents(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"other", "missing"}, listed.Items[0].Projects)
	require.Equal(t, []string{"missing"}, listed.Items[0].UnknownProjects)
	_, err = application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "missing", Image: "example.com/later:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 60, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	listed, err = application.Client(t, testapplication.AdminKey).GetAgents(t.Context())
	require.NoError(t, err)
	require.Empty(t, listed.Items[0].UnknownProjects, "read from the record, at once")

	awaitTargets(t, application, 3)
	open := connectAnswerAgent(t, application, "agent-2")
	require.Len(t, open.welcome.PoolTargets, 3)
	open.Capacity(1, 1, 0)
	assign := open.assigned(t, foreign)
	require.NotEmpty(t, assign.ProjectName)
	require.Equal(t, model.RunStateRunning, awaitRun(t, application, foreign, func(model.Run) bool { return true }).State)
}

// Both connected, each with a backlog: the restricted agent passes over an older run it may not
// take, and
// the free slot of the open one goes to the project that executes fewest (B139), which is never
// the restricted agent's to give.
func TestTheSharesOfTwoBacklogsWithAProjectOnlyOneAgentTakes(t *testing.T) {
	t.Parallel()
	application := routed(t, 200*time.Millisecond)
	_, commit := project(t, application)
	_, requestOther := secondProject(t, application)
	restricted := connectRestrictedAgent(t, application, "agent-1", "other")
	open := connectAnswerAgent(t, application, "agent-2")
	restricted.Capacity(1, 0, 0)
	open.Capacity(1, 0, 0)

	own := requestRef(t, application, commit)
	firstOther, secondOther := requestOther(), requestOther()
	require.Eventually(t, func() bool { // intake ends before the run is offered: all three wait, then the slots open
		_, waiting := application.Execution.Dispatcher.Counts()
		return waiting == 3
	}, 10*time.Second, 10*time.Millisecond)
	time.Sleep(time.Second) //nolint:forbidigo // past the image wait of each, which has to pass: none is passed over for it

	restricted.Capacity(1, 1, 0)
	restricted.assigned(t, firstOther)
	open.Capacity(1, 1, 0)
	open.assigned(t, own) // secondOther is the restricted agent's to take next
	_, waiting := application.Execution.Dispatcher.Counts()
	require.Equal(t, 1, waiting)
	requireQueued(t, application, secondOther)
}

// awaitTargets waits until the pool has read the record's projects: a change reaches it after the
// call that made it answered, and a welcome before that lacks it.
func awaitTargets(t *testing.T, application *testapplication.Application, count int) {
	t.Helper()
	require.Eventually(t, func() bool {
		targets, _ := application.Agents.PoolTargets(model.NewAgentScope(nil, nil))
		return len(targets) == count
	},
		5*time.Second, 10*time.Millisecond)
}

// A change of the pool reaches a restricted agent with the targets of its projects alone.
func TestAChangedPoolSendsARestrictedAgentItsTargetsAlone(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, commit := project(t, application)
	// a refresh after the welcome would send this agent the first project's change, without targets
	awaitTargets(t, application, 1)
	agent := connectRestrictedAgent(t, application, "agent-1", "other")
	require.Empty(t, agent.welcome.PoolTargets)

	secondProject(t, application) // "other", created after the welcome
	var targets protocol.PoolTargets
	agent.Read(protocol.TypePoolTargets, &targets)
	require.Len(t, targets.Targets, 1, "not the first project's")
	require.Equal(t, "other", targets.Targets[0].ProjectName)
	require.NotEmpty(t, commit)

	// The other sender: a change that came between the welcome's read and its write.
	application.Agents.PoolWelcomed(agent.key, agent.welcome.Generation, 0)
	var again protocol.PoolTargets
	agent.Read(protocol.TypePoolTargets, &again)
	require.Equal(t, targets.Targets, again.Targets)
}

// The green of an agent answers only for the projects it takes (B74, B158).
func TestOnlyAnAgentThatTakesTheProjectAnswersForIt(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	projectID, commit := project(t, application)
	digest := "sha256:" + strings.Repeat("d", 64)
	agent := connectRestrictedAgent(t, application, "agent-1", "builder")
	agent.report(t, application, projectID, digest)
	agent.Capacity(2, 1, 0)

	source := requestRef(t, application, commit)
	agent.finish(t, digest, "green")
	awaitRun(t, application, source, func(run model.Run) bool { return run.State == model.RunStateFinished })
	keepLog(t, application, source)
	again := requestRef(t, application, commit)
	answered := awaitRun(t, application, again, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, &source, answered.AnsweredFrom)

	require.NoError(t, agent.Connection.Close())
	require.Eventually(t, func() bool { return application.Agents.PoolDigest(agent.key, projectID, "example.com/sandbox:1") == "" },
		5*time.Second, 10*time.Millisecond)
	second, _ := secondProject(t, application)
	awaitTargets(t, application, 2)
	foreign := connectRestrictedAgent(t, application, "agent-2", "other")
	// A digest it holds all the same: the server drops the report's foreign part (B175), and no
	// other agent's green answers for it.
	foreign.Send(protocol.Pool{Type: protocol.TypePool, Generation: foreign.welcome.PoolGeneration, Projects: []protocol.PoolProject{
		{Project: projectID, Digests: map[string]string{"example.com/sandbox:1": digest}},
		{Project: second, Digests: map[string]string{"example.com/sandbox:1": digest}},
	}})
	require.Eventually(t, func() bool {
		return application.Agents.PoolDigest(foreign.key, second, "example.com/sandbox:1") == digest
	},
		5*time.Second, 10*time.Millisecond)
	require.Empty(t, application.Agents.PoolDigest(foreign.key, projectID, "example.com/sandbox:1"))
	third := requestRef(t, application, commit)
	require.Contains(t, answerOf(t, application, third)["reason"], "no executor holds the image")
}

// A run pinned to a connection that no longer takes its project ends errored and is not in its
// welcome, also when the session is the same.
func TestAHelloThatNamesFewerProjectsEndsItsPinnedRun(t *testing.T) {
	t.Parallel()
	for _, source := range restrictions() {
		t.Run(source.name, func(t *testing.T) {
			t.Parallel()
			aHelloEndsItsForeignRun(t, source)
		})
	}
}

func aHelloEndsItsForeignRun(t *testing.T, source restriction) {
	t.Helper()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	hello := testapplication.NewHello()
	first := application.DialAgent(t, testapplication.AgentDial{Key: key})
	first.Hello(hello)
	first.Capacity(1, 1, 0)
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var assign protocol.Assign
	first.Read(protocol.TypeAssign, &assign)

	source.restrict(t, application, "agent-1", &hello, "other")
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	require.Empty(t, again.Hello(hello).Assignments)

	endedWith(t, application, run, "the agent does not take project builder")
}

// plannerProxy is the planning on an application that has to exist before it can be made.
type plannerProxy struct{ *service.UnitPlanner }

// The units after a build ask the same before one is made: a connection that does not take the
// project gets no unit (B158), and with no other agent the run ends errored at the second of its
// waiting deadlines, its waiting units cancelled (B143).
func TestNoUnitIsMadeForAConnectionThatDoesNotTakeItsProject(t *testing.T) {
	t.Parallel()
	for name, sameSession := range map[string]bool{"the same session": true, "a new session": false} {
		for _, source := range restrictions() {
			t.Run(name+", "+source.name, func(t *testing.T) {
				t.Parallel()
				noUnitForAForeignConnection(t, source, sameSession)
			})
		}
	}
}

func noUnitForAForeignConnection(t *testing.T, source restriction, sameSession bool) {
	t.Helper()
	proxy := &plannerProxy{}
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres,
		testapplication.ExecutionOptions{OnAgents: true, AgentUnits: proxy, AgentAfterFunc: afterFunc})
	runs, stored, planner := treePlanner(t, application, moduleTree{})
	proxy.UnitPlanner = planner // before any agent dials, so before anything asks
	hello := testapplication.NewHello()
	setup := queueUnitsRun(t, application, hello)
	require.NoError(t, runs.InOneTransaction(t.Context(), "queueRun", func(ctx context.Context) error {
		run, err := runs.ByID(ctx, setup.run)
		if err != nil {
			return err
		}
		return planner.RunQueued(ctx, *run)
	}))
	build := builds(t, setup.agent)
	finishBuildWithUnits(t, setup.agent, build)
	require.Eventually(t, func() bool {
		waiting, err := stored.Queued(t.Context(), setup.run, nil, 10)
		return err == nil && len(waiting) == 2
	}, 20*time.Second, 20*time.Millisecond)
	require.NoError(t, setup.agent.Connection.Close())
	if !sameSession {
		hello.Session = uuid.New()
	}
	source.restrict(t, application, "agent-1", &hello, "other")
	again := application.DialAgent(t, testapplication.AgentDial{Key: setup.key})
	again.Hello(hello)
	again.Capacity(2, 2, 0)
	requireNoAssign(t, again)
	require.Zero(t, unitRows(t, setup))

	// the application under test waits for no image, so a unit's waiting deadlines are
	// armed as already due
	due := func(delay time.Duration) bool { return delay < 0 }
	awaitTimer(t, armed, due).work() // the first waiting deadline
	awaitTimer(t, armed, due).work() // the last one

	endedWith(t, application, setup.run, "no connected agent takes project builder")
	ended, err := application.Runs.ByID(t.Context(), setup.run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	waiting, err := stored.Queued(t.Context(), setup.run, nil, 10)
	require.NoError(t, err)
	require.Empty(t, waiting, "the waiting units are cancelled with the run")
	require.Zero(t, unitRows(t, setup))
}

// finishBuildWithUnits ends the build green with two test binaries and no free slot for them.
func finishBuildWithUnits(t *testing.T, agent *testapplication.FakeAgent, build protocol.Assign) {
	t.Helper()
	results, reference, err := protocol.NewUnitResults(build.Assignment, build.Fence, twoBinaries(t))
	require.NoError(t, err)
	agent.Send(results)
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, UnitResults: &reference,
	})
	agent.Capacity(2, 0, build.Seq)
}

// A unit is given up where its agent takes its run's project no longer, also one of a run another
// agent built: the welcome does not give it that agent again (B158).
func TestAUnitOfARunAnotherAgentBuiltIsNotGivenAgain(t *testing.T) {
	t.Parallel()
	for _, source := range restrictions() {
		t.Run(source.name, func(t *testing.T) {
			t.Parallel()
			aForeignUnitIsNotGivenAgain(t, source)
		})
	}
}

func aForeignUnitIsNotGivenAgain(t *testing.T, source restriction) {
	t.Helper()
	plan := &planOf{units: 1}
	afterFunc, _ := deadlines()
	setup := unitsRunWith(t, plan, afterFunc, testapplication.NewHello())
	build := builds(t, setup.agent)
	finishBuild(setup.agent, build, 0)
	require.Eventually(t, func() bool { return len(plan.decisions()) == 1 }, 20*time.Second, 20*time.Millisecond)

	_, key := setup.application.IssueAgentKey(t, "agent-2")
	hello := testapplication.NewHello()
	other := setup.application.DialAgent(t, testapplication.AgentDial{Key: key})
	other.Hello(hello)
	holdsImage(other, setup.project)
	other.Capacity(2, 2, 0)
	var unit protocol.Assign
	other.Read(protocol.TypeAssign, &unit)

	require.NoError(t, other.Connection.Close())
	source.restrict(t, setup.application, "agent-2", &hello, "other")
	again := setup.application.DialAgent(t, testapplication.AgentDial{Key: key})

	require.Empty(t, again.Hello(hello).Assignments)
	require.Eventually(t, func() bool { return refusedUnits(plan) == 1 }, 20*time.Second, 20*time.Millisecond)
}

// A hello that no longer names the project ends what the agent holds of it, delivered or not, as
// it does a whole run; neither the welcome nor a later offer gives it that agent again (B158).
func TestAHelloThatDropsTheProjectGivesUpTheDeliveredUnits(t *testing.T) {
	t.Parallel()
	for _, source := range restrictions() {
		t.Run(source.name, func(t *testing.T) {
			t.Parallel()
			droppingTheProjectGivesUpItsUnits(t, source)
		})
	}
}

func droppingTheProjectGivesUpItsUnits(t *testing.T, source restriction) {
	t.Helper()
	plan := &planOf{units: 3}
	hello := testapplication.NewHello()
	afterFunc, _ := deadlines()
	setup := unitsRunWith(t, plan, afterFunc, hello)
	builtWithAUnit(t, setup.agent)
	require.Eventually(t, func() bool { return unitRows(t, setup) == 2 }, 20*time.Second, 20*time.Millisecond)

	require.NoError(t, setup.agent.Connection.Close())
	source.restrict(t, setup.application, "agent-1", &hello, "other")
	again := setup.application.DialAgent(t, testapplication.AgentDial{Key: setup.key})
	require.Empty(t, again.Hello(hello).Assignments)
	again.Capacity(2, 2, 0)

	require.Eventually(t, func() bool { return refusedUnits(plan) == 2 }, 20*time.Second, 20*time.Millisecond)
	requireNoAssign(t, again)
	require.Equal(t, 2, unitRows(t, setup), "no unit is made for it again")
	require.Equal(t, 2, refusedUnits(plan), "each is given up once")
}

// refusedUnits counts the units the planning was told are given up for their project.
func refusedUnits(plan *planOf) (refused int) {
	for _, decided := range plan.decisions() {
		if decided.Kind == model.AssignmentKindUnit && decided.State == model.AssignmentStateGivenUp &&
			decided.Outcome.Summary == model.SummaryForeignProject("builder") {
			refused++
		}
	}
	return refused
}

// The binaries are the server's once the build ended (B144): where its agent takes the project no
// longer, another one that does gets the units.
func TestAnotherAgentGetsTheUnitsOfABuildAgentThatDropsTheProject(t *testing.T) {
	t.Parallel()
	for _, source := range restrictions() {
		t.Run(source.name, func(t *testing.T) {
			t.Parallel()
			anotherAgentGetsTheUnits(t, source)
		})
	}
}

func anotherAgentGetsTheUnits(t *testing.T, source restriction) {
	t.Helper()
	plan := &planOf{units: 1}
	hello := testapplication.NewHello()
	afterFunc, _ := deadlines()
	setup := unitsRunWith(t, plan, afterFunc, hello)
	build := builds(t, setup.agent)
	finishBuild(setup.agent, build, 0)
	require.Eventually(t, func() bool { return len(plan.decisions()) == 1 }, 20*time.Second, 20*time.Millisecond)
	require.NoError(t, setup.agent.Connection.Close())
	source.restrict(t, setup.application, "agent-1", &hello, "other")
	foreign := setup.application.DialAgent(t, testapplication.AgentDial{Key: setup.key})
	foreign.Hello(hello)
	foreign.Capacity(2, 2, 0)

	_, key := setup.application.IssueAgentKey(t, "agent-2")
	other := setup.application.DialAgent(t, testapplication.AgentDial{Key: key})
	other.Hello(testapplication.NewHello())
	holdsImage(other, setup.project)
	other.Capacity(2, 2, 0)

	var unit protocol.Assign
	other.Read(protocol.TypeAssign, &unit)
	require.NotEqual(t, build.Assignment, unit.Assignment)
	requireNoAssign(t, foreign)
}

// builds gives the units run's agent its slots and takes the build's assign.
func builds(t *testing.T, agent *testapplication.FakeAgent) (build protocol.Assign) {
	t.Helper()
	agent.Capacity(2, 2, 0)
	agent.Read(protocol.TypeAssign, &build)
	return build
}

// finishBuild ends the build green.
func finishBuild(agent *testapplication.FakeAgent, build protocol.Assign, free int) {
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	agent.Capacity(2, free, build.Seq)
}

func unitRows(t *testing.T, setup unitsRunSetup) (rows int) {
	t.Helper()
	require.NoError(t, setup.application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM assignments WHERE run_id = $1 AND kind = 'unit'", setup.run).Scan(&rows))
	return rows
}

// requireNoAssign reads the agent's frames until noEventWait brings none: none of them assigns.
func requireNoAssign(t *testing.T, agent *testapplication.FakeAgent) {
	t.Helper()
	for {
		frame, err := agent.Next(noEventWait) // no event says that no assign is still to come
		if err != nil {
			return
		}
		kind, err := protocol.TypeOf(frame)
		require.NoError(t, err)
		require.NotEqual(t, protocol.TypeAssign, kind, "%s", frame)
	}
}
