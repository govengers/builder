package service_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

const (
	firstImage  = "example.com/sandbox:1" // the image of project()
	secondImage = "example.com/sandbox:2"
)

// routed is an application on agents whose runs wait up to imageWait for an agent with their image.
func routed(t *testing.T, imageWait time.Duration) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentImageWait: imageWait})
}

// holds sends the agent's pool report naming the project's images it has, none for an empty list,
// and waits until the hub took it.
func (a *answerAgent) holds(t *testing.T, application *testapplication.Application, project uuid.UUID, images ...string) {
	t.Helper()
	digests := map[string]string{}
	for _, image := range images {
		digests[image] = "sha256:" + strings.Repeat("d", 64)
	}
	a.Send(protocol.Pool{Type: protocol.TypePool, Generation: a.welcome.PoolGeneration, Projects: []protocol.PoolProject{{Project: project, Digests: digests}}})
	for _, image := range images {
		require.Eventually(t, func() bool { return application.Agents.PoolDigest(a.key, project, image) != "" }, 5*time.Second, 10*time.Millisecond)
	}
}

// assigned reads the agent's next assign and requires it to be the run's.
func (a *answerAgent) assigned(t *testing.T, run uuid.UUID) protocol.Assign {
	t.Helper()
	var assign protocol.Assign
	a.Read(protocol.TypeAssign, &assign)
	require.Equal(t, run, assign.Assignment)
	return assign
}

func requireQueued(t *testing.T, application *testapplication.Application, run uuid.UUID) {
	t.Helper()
	require.Equal(t, model.RunStateQueued, awaitRun(t, application, run, func(model.Run) bool { return true }).State)
}

// requireStillWaiting requires that run waits though the dispatch looked at it with all that agent
// sent: once it waits there, a report of the agent's slots has it looked at again, and the counts
// show the walk's decision at once, before any write of it.
func requireStillWaiting(t *testing.T, application *testapplication.Application, agent *testapplication.FakeAgent, run uuid.UUID) {
	t.Helper()
	waits := func() bool {
		_, waiting := application.Execution.Dispatcher.Counts()
		return waiting == 1
	}
	require.Eventually(t, waits, testapplication.AwaitDeadline, 5*time.Millisecond)
	agent.AwaitTaken()
	require.True(t, waits())
	requireQueued(t, application, run)
}

// secondProject is a project "other" of secondImage, and a run of it.
func secondProject(t *testing.T, application *testapplication.Application) (uuid.UUID, func() uuid.UUID) {
	t.Helper()
	id, commit := seededSecondProject(t, application)
	return id, func() uuid.UUID { return requestOther(t, application, commit) }
}

// requestOther requests a run of the project "other" and answers its id once the server has its
// commit.
func requestOther(t *testing.T, application *testapplication.Application, commit string) uuid.UUID {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "other", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	return application.AwaitIntake(t, requested.ID).ID
}

// seededSecondProject creates the project "other" and answers its id and a commit on its origin.
func seededSecondProject(t *testing.T, application *testapplication.Application) (uuid.UUID, string) {
	t.Helper()
	admin := application.Client(t, testapplication.AdminKey)
	created, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "other", Image: secondImage,
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(created.ID), commit+":refs/bases/seed")
	return created.ID, commit
}

func TestEveryRunGoesToTheAgentWithItsImage(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Hour)
	projectID, commit := project(t, application)
	holder := connectAnswerAgent(t, application, "agent-1")
	without := connectAnswerAgent(t, application, "agent-2")
	holder.holds(t, application, projectID, firstImage)
	without.holds(t, application, projectID)
	without.Capacity(10, 10, 0) // by free slots alone it would take every run
	holder.Capacity(10, 10, 0)

	for range 10 {
		holder.assigned(t, requestRef(t, application, commit))
	}
}

// A run that waits for its busy agent keeps its place and holds back none another agent takes.
func TestARunWaitingForABusyAgentHoldsBackNoOther(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Hour)
	projectID, commit := project(t, application)
	otherID, requestOther := secondProject(t, application)
	busy := connectAnswerAgent(t, application, "agent-1")
	idle := connectAnswerAgent(t, application, "agent-2")
	busy.holds(t, application, projectID, firstImage)
	idle.holds(t, application, otherID, secondImage)
	busy.Capacity(1, 0, 0)
	idle.Capacity(1, 1, 0)

	waiting := requestRef(t, application, commit)
	other := requestOther()
	idle.assigned(t, other)
	requireQueued(t, application, waiting)

	busy.Capacity(1, 1, 0)
	busy.assigned(t, waiting)
	event := application.Events.AwaitFields(t, map[string]string{"name": "run.assign", "run.id": waiting.String()})
	require.Equal(t, true, event["assign"].(map[string]any)["waited_for_image"])
}

// A run whose image no agent reports waits for one and then goes to any free agent, which ends it.
func TestARunWithAnImageNoAgentReportsIsAssignedAfterTheWait(t *testing.T) {
	t.Parallel()
	const wait = 2 * time.Second
	application := routed(t, wait)
	_, commit := project(t, application)
	agent := connectAnswerAgent(t, application, "agent-1")
	agent.Capacity(1, 1, 0)

	requested := time.Now()
	run := requestRef(t, application, commit)
	assign := agent.assigned(t, run)
	require.GreaterOrEqual(t, time.Since(requested), wait)
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "errored", Summary: "the image is missing: " + firstImage}})
	endedWith(t, application, run, "the image is missing: "+firstImage)
}

// A run offered before any agent said hello, as after a restart, and one an agent reconnecting
// without its report yet could take: each waits, and the report that arrives assigns it at once.
func TestAReportThatArrivesAssignsTheWaitingRun(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Hour)
	projectID, commit := project(t, application)
	run := requestRef(t, application, commit)

	agent := connectAnswerAgent(t, application, "agent-1")
	agent.Capacity(1, 1, 0)
	requireStillWaiting(t, application, agent.FakeAgent, run)

	agent.holds(t, application, projectID, firstImage)
	agent.assigned(t, run)
}

// The agent that has the image reconnects: until its new report the run goes to no other.
func TestAReconnectWithoutAReportSendsNoRunElsewhere(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Hour)
	projectID, commit := project(t, application)
	holder := connectAnswerAgent(t, application, "agent-1")
	holder.holds(t, application, projectID, firstImage)
	holder.Capacity(1, 0, 0)
	other := connectAnswerAgent(t, application, "agent-2")
	other.holds(t, application, projectID)
	other.Capacity(1, 1, 0)
	run := requestRef(t, application, commit)

	back := application.DialAgent(t, testapplication.AgentDial{Key: holder.keyOf})
	holder.FakeAgent, holder.welcome = back, back.Hello(holder.hello)
	require.Empty(t, application.Agents.PoolDigest(holder.key, projectID, firstImage), "the report was the former connection's")
	holder.Capacity(1, 1, 0)
	requireStillWaiting(t, application, holder.FakeAgent, run)

	holder.holds(t, application, projectID, firstImage)
	holder.assigned(t, run)
}

// awaitTargetImages reads the agent's target frames until one names exactly images, and reports
// under its generation from then on.
func (a *answerAgent) awaitTargetImages(t *testing.T, images ...string) {
	t.Helper()
	var named []string
	for !slices.Equal(named, images) {
		var targets protocol.PoolTargets
		a.Read(protocol.TypePoolTargets, &targets)
		named = named[:0]
		for _, target := range targets.Targets {
			named = append(named, target.Image)
		}
		a.welcome.PoolGeneration = targets.Generation
	}
}

// A run queued before its project changed its image still finds an agent: its image stays a
// target while the run is open, so an agent that connects only after the change is told of it, and
// a read after the run's end drops it (B91, B143).
func TestAChangedProjectImageLeavesAQueuedRunItsAgent(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Hour)
	projectID, commit := project(t, application)
	run := requestRef(t, application, commit) // committed just before the change
	setImage := func(image string) {
		_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: &image}, nil)
		require.NoError(t, err)
	}
	setImage(secondImage)
	require.Eventually(t, func() bool {
		targets, _ := application.Agents.PoolTargets(model.NewAgentScope(nil, nil))
		return len(targets) == 2
	}, 10*time.Second, 10*time.Millisecond, "the former image stays with its open run")

	holder := connectAnswerAgent(t, application, "agent-1")
	named := []string{}
	for _, target := range holder.welcome.PoolTargets {
		named = append(named, target.Image)
	}
	require.Equal(t, []string{firstImage, secondImage}, named)
	holder.holds(t, application, projectID, firstImage, secondImage)
	holder.Capacity(1, 0, 0)
	other := connectAnswerAgent(t, application, "agent-2")
	other.holds(t, application, projectID, secondImage)
	other.Capacity(1, 1, 0)
	requireStillWaiting(t, application, other.FakeAgent, run)
	holder.Capacity(1, 1, 0)
	assign := holder.assigned(t, run)
	require.Equal(t, firstImage, assign.Image)

	holder.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: run, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "errored", Summary: "the image is missing: " + firstImage}})
	endedWith(t, application, run, "the image is missing: "+firstImage)
	const thirdImage = "example.com/sandbox:3"
	setImage(thirdImage) // a change of a project reads the targets again: no open run names a former image
	holder.awaitTargetImages(t, thirdImage)
}

// A digest the pool holds for the routing answers no run (B74): the project's image changed from A
// to B, A moved, and before the agent's report of A again the run of A executes.
func TestAFormerImagesDigestAnswersNoRun(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	projectID, commit := project(t, application)
	agent := connectAnswerAgent(t, application, "agent-1")
	digest := "sha256:" + strings.Repeat("d", 64)
	agent.holds(t, application, projectID, firstImage)
	agent.Capacity(2, 1, 0)
	green := requestRef(t, application, commit)
	agent.finish(t, digest, "green")
	awaitRun(t, application, green, func(run model.Run) bool { return run.State == model.RunStateFinished })
	keepLog(t, application, green)

	setImage := func(image string) {
		_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: &image}, nil)
		require.NoError(t, err)
	}
	setImage(secondImage)
	agent.holds(t, application, projectID, secondImage)
	setImage(firstImage)
	require.Empty(t, mustKeys(t, application, projectID), "the newest report does not name the image")

	again := requestRef(t, application, commit)
	require.Contains(t, answerOf(t, application, again)["reason"], "no executor holds the image")
}

// A run that waited longer than the wait behind its busy holder waits anew once the holder's
// connection ends, by a reconnect or without one, and then goes to another agent.
func TestTheEndOfTheHoldersConnectionStartsTheWaitAnew(t *testing.T) {
	t.Parallel()
	for name, reconnects := range map[string]bool{"reconnect": true, "disconnect": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const wait = 3 * time.Second
			application := routed(t, wait)
			projectID, commit := project(t, application)
			holder := connectAnswerAgent(t, application, "agent-1")
			holder.holds(t, application, projectID, firstImage)
			holder.Capacity(1, 0, 0)
			other := connectAnswerAgent(t, application, "agent-2")
			other.holds(t, application, projectID)
			other.Capacity(1, 1, 0) // free from the start: nothing but the holder's end brings a walk
			run := requestRef(t, application, commit)
			time.Sleep(wait + 500*time.Millisecond) //nolint:forbidigo // the run ages past the wait

			left := time.Now()
			if reconnects {
				back := application.DialAgent(t, testapplication.AgentDial{Key: holder.keyOf})
				back.Hello(holder.hello)
			} else {
				require.NoError(t, holder.Connection.Close())
			}
			require.Eventually(t, func() bool { return application.Agents.PoolDigest(holder.key, projectID, firstImage) == "" },
				5*time.Second, 10*time.Millisecond)
			other.assigned(t, run)
			require.GreaterOrEqual(t, time.Since(left), wait)
		})
	}
}

// The second run of a recipe goes to the agent that executed the first, though another has more
// free slots; the event says how it went (B155).
func TestARunGoesBackToTheAgentThatExecutedItsRecipe(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Hour)
	projectID, commit := project(t, application)
	first := connectAnswerAgent(t, application, "agent-1")
	second := connectAnswerAgent(t, application, "agent-2")
	first.holds(t, application, projectID, firstImage)
	second.holds(t, application, projectID, firstImage)
	second.Capacity(8, 0, 0)
	first.Capacity(8, 8, 0)
	earlier := requestRef(t, application, commit)
	seen := first.assigned(t, earlier).Seq

	second.Capacity(8, 8, 0)
	first.Capacity(8, 7, seen)
	later := requestRef(t, application, commit)
	first.assigned(t, later)

	for run, outcome := range map[uuid.UUID]string{earlier: "none", later: "kept"} {
		event := application.Events.AwaitFields(t, map[string]string{"name": "run.assign", "run.id": run.String()})
		require.Equal(t, outcome, event["assign"].(map[string]any)["affinity"])
	}
}
