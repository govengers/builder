package service_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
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

// The places a split run's followers are still to take are not given to a run that goes last, and
// those they leave over are (B174).
func TestARunThatGoesLastLeavesTheFollowersTheirPlaces(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, key := application.IssueAgentKey(t, "agent-1")
	_, commit := splitProject(t, application, buildsAndTests()...)
	_, otherCommit := seededSecondProject(t, application)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(3, 3, 0)
	split := requestRef(t, application, commit)
	var build protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	agent.Capacity(3, 2, build.Seq)
	waiting, stop := context.WithTimeout(t.Context(), testapplication.AwaitDeadline)
	defer stop()
	_, looked := application.Events.Next(waiting, map[string]string{"name": "run.merge_parts", "run.id": split.String()})
	require.True(t, looked, "the split run was looked at")

	yielding := requestLast(t, application, "other", otherCommit)
	require.Eventually(t, func() bool {
		executing, queued := application.Execution.Dispatcher.Counts()
		return executing == 1 && queued == 1
	}, testapplication.AwaitDeadline, 10*time.Millisecond, "two places are free and both owed")

	keepFile(t, application, build.Assignment, "sandbox/test")
	_, err := application.Runs.Finish(t.Context(), build.Assignment, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, model.Stages{})
	require.NoError(t, err)
	agent.Capacity(3, 3, build.Seq)

	var assigned []uuid.UUID
	for range 3 {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		assigned = append(assigned, assign.Assignment)
	}
	require.Contains(t, assigned, yielding, "the third place is owed to no part")
	for label, part := range partsOfRun(t, application, split) {
		if part.Part == "service" {
			require.Contains(t, assigned, part.ID, label)
		}
	}
}

// The followers of a red part are not to come: their places go to a run that goes last while
// another part of the split run still runs (B174).
func TestARedPartsFollowersKeepNoPlaceFree(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, key := application.IssueAgentKey(t, "agent-1")
	_, commit := splitProject(t, application, append(buildsAndTests(), api.RecipePart{Name: "slow"})...)
	_, otherCommit := seededSecondProject(t, application)
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(3, 3, 0)
	requestRef(t, application, commit)
	assigned := map[uuid.UUID]protocol.Assign{}
	var seen int64
	for range 2 { // the build and the part that stays running
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		assigned[assign.Assignment], seen = assign, max(seen, assign.Seq)
	}
	agent.Capacity(3, 1, seen)
	var build uuid.UUID
	for id := range assigned {
		recorded, err := application.Runs.ByID(t.Context(), id)
		require.NoError(t, err)
		if recorded.Part == "build" {
			build = id
		}
	}
	yielding := requestLast(t, application, "other", otherCommit)

	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: build, Fence: assigned[build].Fence, Digest: digestOfTests,
		Outcome: protocol.Outcome{Verdict: "red", ExitCode: new(1)},
	})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build, Fence: assigned[build].Fence}) // its whole log: it merges
	agent.Capacity(3, 2, seen)

	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, yielding, assign.Assignment)
}
