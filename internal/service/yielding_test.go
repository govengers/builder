package service_test

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
	"github.com/govengers/livewire/client"
)

// requestLast requests a run that goes last and answers its id once the server has its commit.
func requestLast(t *testing.T, application *testapplication.Application, project, commit string) uuid.UUID {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).
		RequestRun(t.Context(), api.RequestRunRequest{Project: project, Recipe: "check", Ref: &commit, Last: new(true)}, nil)
	require.NoError(t, err)
	require.True(t, requested.Run.Last)
	return application.AwaitIntake(t, requested.ID).ID
}

func TestARunCannotGoFirstAndLast(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, commit := project(t, application)

	_, err := application.Client(t, testapplication.AdminKey).
		RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, First: new(true), Last: new(true)}, nil)

	var refusal *client.Error
	require.ErrorAs(t, err, &refusal)
	require.Equal(t, map[string]string{"last": "cannot be combined with first"}, refusal.Fields)
}

// A units run cannot go last: the request is refused, also where the recipe declares units only
// since it was last asked for, and a units run asked for is not turned into one by a repeat.
func TestAUnitsRunCannotGoLast(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: &planOf{units: 1}})
	_, commit := project(t, application)
	admin := application.Client(t, testapplication.AdminKey)
	requestLast(t, application, "builder", commit) // as a command recipe it may
	recipes := []api.Recipe{{Name: "check", Units: &api.RecipeUnits{Kind: "go", Packages: []string{"./..."}}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}}
	_, err := admin.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Recipes: recipes}, nil)
	require.NoError(t, err)
	requestID := uuid.New()
	request := api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, RequestID: &requestID}

	_, refused := admin.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, Last: new(true)}, nil)
	_, err = admin.RequestRun(t.Context(), request, nil)
	require.NoError(t, err)
	request.Last = new(true)
	_, repeated := admin.RequestRun(t.Context(), request, nil)

	var refusal *client.Error
	require.ErrorAs(t, refused, &refusal)
	require.Equal(t, http.StatusBadRequest, refusal.Status)
	require.Equal(t, map[string]string{"last": "cannot be used with recipe check, which declares units"}, refusal.Fields)
	require.ErrorAs(t, repeated, &refusal)
	require.Equal(t, http.StatusConflict, refusal.Status)
}

// A run that goes last waits for a run requested after it, on the agents' dispatch, which is
// offered both from the record (B174).
func TestARunRequestedLaterPassesTheOneThatGoesLast(t *testing.T) {
	t.Parallel()
	queue := agentQueue(t, 1).(*dispatchQueue)
	yielding := requestLast(t, queue.application, projectA, queue.commit)
	require.Eventually(t, func() bool {
		executing, waiting := queue.counts()
		return executing+waiting == 1
	}, 10*time.Second, 5*time.Millisecond)
	later := queue.offer(projectB)

	queue.open()

	require.Equal(t, later, queue.started())
	queue.finish(later)
	require.Equal(t, yielding, queue.started())
}

// agentWithSlots is a fake agent with the slots, which reports both images' digest with what it
// finished.
func agentWithSlots(t *testing.T, application *testapplication.Application, name string, slots int) *answerAgent {
	t.Helper()
	agent := connectAnswerAgent(t, application, name)
	agent.Capacity(slots, slots, 0)
	return agent
}

// finishWhole ends the assignment as the agent does, with the verdict and then its whole log.
func finishWhole(agent *answerAgent, assign protocol.Assign, verdict string, exit int) {
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digestOfTests,
		Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit},
	})
}

// requireHeldBack requires that the run stays queued through more than one look at the record.
func requireHeldBack(t *testing.T, application *testapplication.Application, run uuid.UUID) {
	t.Helper()
	testwait.Never(t, func() bool {
		recorded, err := application.Runs.ByID(t.Context(), run)
		return err != nil || recorded.State != model.RunStateQueued
	}, 3*time.Second, 50*time.Millisecond)
}

// While a split run runs, work that goes last is not given out, whatever places are free: its
// followers are not queued yet, and after a red part whose log is missing it still runs. Once it
// ended, the next look gives the work out (B174).
func TestARunThatGoesLastWaitsWhileASplitRunRuns(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, commit := splitProject(t, application, buildsAndTests()...)
	_, otherCommit := seededSecondProject(t, application)
	agent := agentWithSlots(t, application, "agent-1", 3)
	split := requestRef(t, application, commit)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	agent.Capacity(3, 2, build.Seq)

	yielding := requestLast(t, application, "other", otherCommit)
	requireHeldBack(t, application, yielding)

	finishWhole(agent, build, "red", 1)
	agent.Capacity(3, 3, build.Seq)
	requireHeldBack(t, application, yielding) // the build's log is still to come

	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	agent.assigned(t, yielding)
	awaitRun(t, application, split, func(run model.Run) bool { return run.State == model.RunStateFinished })
}

// An ordinary run that was queued more than an hour ago holds the last work back no longer, and
// still gets a slot that frees up before it (B174).
func TestAnOrdinaryRunQueuedForHoursStillGoesBeforeTheLastWork(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct{ slots, maximum int }{
		"one slot frees up":                  {slots: 1},
		"its project may execute no further": {slots: 2, maximum: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := agentQueue(t, table.slots).(*dispatchQueue)
			if table.maximum > 0 {
				queue.limit(projectA, table.maximum)
			}
			queue.open()
			running := queue.offer(projectA)
			require.Equal(t, running, queue.started())
			older := queue.offer(projectA)
			yielding := requestLast(t, queue.application, projectB, queue.otherCommit)
			requireHeldBack(t, queue.application, yielding)

			_, err := queue.application.Pool.Exec(t.Context(), "UPDATE runs SET queued_at = now() - interval '2 hours' WHERE id = $1", older)
			require.NoError(t, err)

			if table.maximum > 0 { // the older run cannot use the free slot: the last one gets it
				require.Equal(t, yielding, queue.started())
				return
			}
			requireHeldBack(t, queue.application, yielding)
			queue.finish(running)
			require.Equal(t, older, queue.started())
			queue.finish(older)
			require.Equal(t, yielding, queue.started())
		})
	}
}

// Every part and repeat row of a run that goes last carries the flag: one without it would hold
// back its own siblings (B174).
func TestEveryPartOfARunThatGoesLastGoesLast(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, commit := splitProject(t, application, buildsAndTests()...)
	agent := agentWithSlots(t, application, "agent-1", 3)
	split := requestLast(t, application, "builder", commit)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	keepFile(t, application, build.Assignment, "sandbox/test")
	finishWhole(agent, build, "green", 0)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	agent.Capacity(3, 3, build.Seq)

	for range 2 {
		var follower protocol.Assign
		agent.Read(protocol.TypeAssign, &follower)
	}

	parts := partsOfRun(t, application, split)
	require.Len(t, parts, 3)
	for label, part := range parts {
		require.True(t, part.Last, label)
	}
}

// An ordinary run that waits for the agent with its image holds back the last work from the free
// agent without it.
func TestARunThatGoesLastTakesNoSlotFromARunWaitingForItsImage(t *testing.T) {
	t.Parallel()
	application := routed(t, time.Minute)
	projectID, commit := project(t, application)
	otherID, otherCommit := seededSecondProject(t, application)
	holder := connectAnswerAgent(t, application, "agent-1")
	holder.holds(t, application, projectID, firstImage)
	holder.Capacity(1, 1, 0)
	running := requestRef(t, application, commit)
	holder.assigned(t, running)
	free := connectAnswerAgent(t, application, "agent-2")
	free.holds(t, application, otherID, secondImage)
	free.Capacity(1, 1, 0)
	waiting := requestRef(t, application, commit)

	yielding := requestLast(t, application, "other", otherCommit)

	requireHeldBack(t, application, yielding)
	requireQueued(t, application, waiting)
}

// A split run's closing part is work on its way like the run's other parts, also where its project
// executes no more than one at once.
func TestARunThatGoesLastWaitsForTheClosingPartOfASplitRun(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	commit := closingProject(t, application, api.RecipePart{Name: "build"})
	_, otherCommit := seededSecondProject(t, application)
	agent := agentWithSlots(t, application, "agent-1", 2)
	_, err := application.Client(t, testapplication.AdminKey).UpdateProject(t.Context(),
		apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{MaximumRunning: new(1)}, nil)
	require.NoError(t, err)
	requestRef(t, application, commit)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	agent.Capacity(2, 1, build.Seq)
	yielding := requestLast(t, application, "other", otherCommit)
	requireHeldBack(t, application, yielding)

	finishWhole(agent, build, "green", 0)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	agent.Capacity(2, 2, build.Seq)
	var closing protocol.Assign
	agent.Read(protocol.TypeAssign, &closing)
	require.NotEqual(t, yielding, closing.Assignment)
	agent.Capacity(2, 1, closing.Seq)
	requireHeldBack(t, application, yielding)

	finishWhole(agent, closing, "green", 0)
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: closing.Assignment, Fence: closing.Fence})
	agent.Capacity(2, 2, closing.Seq)
	agent.assigned(t, yielding)
}

// A run of many parts that goes last runs beside ordinary runs that come in its middle: its parts
// that have not started wait, the ordinary runs get the next places that come free, and afterwards
// it goes on to a green verdict (B174).
func TestOrdinaryRunsPassTheWaitingPartsOfARunThatGoesLast(t *testing.T) {
	t.Parallel()
	const slots, partRuns = 3, 19
	parts := []api.RecipePart{{Name: "build", Outputs: []string{"sandbox/test"}}}
	for _, name := range []string{"lint", "unit", "rest", "takeover", "ui", "generated", "docs", "race"} {
		parts = append(parts, api.RecipePart{Name: name})
	}
	parts = append(parts, api.RecipePart{Name: "service", Shards: new(10), Needs: []string{"build"}})
	application := onAgents(t)
	_, commit := splitProject(t, application, parts...)
	_, otherCommit := seededSecondProject(t, application)
	agent := agentWithSlots(t, application, "agent-1", slots)
	held, started, seen := []protocol.Assign{}, 0, int64(0)
	take := func() protocol.Assign {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		held, seen = append(held, assign), assign.Seq
		return assign
	}
	end := func(position int) {
		assign := held[position]
		finishWhole(agent, assign, "green", 0)
		agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence})
		held = slices.Delete(held, position, position+1)
		agent.Capacity(slots, slots-len(held), seen)
	}
	split := requestLast(t, application, "builder", commit)
	for range slots { // the build and the two parts declared next
		take()
	}
	started = slots
	build := partsOfRun(t, application, split)["build"].ID // the three writes send in any order
	position := slices.IndexFunc(held, func(assign protocol.Assign) bool { return assign.Assignment == build })
	require.NotEqual(t, -1, position, "the build is among the first")
	held[0], held[position] = held[position], held[0]
	ordinary := []uuid.UUID{requestOther(t, application, otherCommit), requestOther(t, application, otherCommit)}

	for _, run := range ordinary { // one of the two other parts ends, then the other
		end(1)
		require.Equal(t, run, take().Assignment)
	}
	waiting := 0
	for _, part := range partsOfRun(t, application, split) {
		if part.State == model.RunStateQueued {
			waiting++
		}
	}
	require.Equal(t, len(parts)-1-slots, waiting, "the parts that need no build have not started")

	keepFile(t, application, held[0].Assignment, "sandbox/test")
	for started < partRuns || len(held) > 0 {
		if started < partRuns && len(held) < slots {
			require.NotContains(t, ordinary, take().Assignment)
			started++
			continue
		}
		end(0)
	}

	finished := awaitRun(t, application, split, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Len(t, partsOfRun(t, application, split), partRuns)
}
