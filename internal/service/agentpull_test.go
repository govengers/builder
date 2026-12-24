package service_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
)

// A run whose image an agent pulls stays queued; once no agent brings it, an agent takes the run
// and its end names why the pull failed (B145).
func TestARunWaitsForItsImagesPullAndEndsWithItsReason(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentPullWait: time.Hour, AgentImageWait: 200 * time.Millisecond})
	projectID, commit := project(t, application)
	agent := connectAnswerAgent(t, application, "agent-1")
	const image = "example.com/sandbox:1"
	says := func(pull protocol.PoolPull) {
		agent.Send(protocol.Pool{
			Type: protocol.TypePool, Generation: agent.welcome.PoolGeneration,
			Projects: []protocol.PoolProject{{Project: projectID, Digests: map[string]string{}}}, Pulls: []protocol.PoolPull{pull},
		})
	}
	pulling := func() []string {
		agents, err := application.Agents.List(t.Context())
		require.NoError(t, err)
		return agents[0].Pulling
	}
	says(protocol.PoolPull{Image: image, State: protocol.PullPulling})
	require.Eventually(t, func() bool {
		agents, err := application.Agents.List(t.Context())
		return err == nil && len(agents) == 1 && len(agents[0].Pulling) == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{image}, pulling())
	agent.Capacity(2, 1, 0)

	run := requestRef(t, application, commit)
	testwait.Never(t, func() bool {
		waiting, err := application.Runs.ByID(t.Context(), run)
		return err != nil || waiting.State != model.RunStateQueued
	}, 500*time.Millisecond, 20*time.Millisecond)

	says(protocol.PoolPull{Image: image, State: protocol.PullRetrying, Failures: 3, Reason: "denied"})
	var assign protocol.Assign
	agent.Read(protocol.TypeAssign, &assign)
	require.Equal(t, run, assign.Assignment)
	require.Eventually(t, func() bool {
		agents, err := application.Agents.List(t.Context())
		return err == nil && len(agents[0].Pulling) == 0
	}, 5*time.Second, 10*time.Millisecond)

	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence,
		Outcome: protocol.Outcome{Verdict: "errored", Summary: model.SummaryImageMissing + image},
	})
	ended := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, "the image cannot be pulled: denied", ended.Summary)
}
