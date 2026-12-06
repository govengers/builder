package service_test

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// The stages and metrics of an agent's run (B99), driven by a fake agent over a real socket.

// agentMetric is the test application's metric of that name and labels, or nil.
func agentMetric(t *testing.T, application *testapplication.Application, name string, labels map[string]string) *dto.Metric {
	t.Helper()
	families, err := application.Execution.Metrics.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return labelled(family, labels)
		}
	}
	return nil
}

// An agent's run records its queue to its agent taken, the assignment's commit, the agent's
// receipt of the assign and the leader's receipt of the verdict; its launch is measured by its
// sandbox, its assignment counted.
func TestAnAgentsRunRecordsItsStagesAndItsLaunch(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	delivered := time.Now().UTC().Truncate(time.Microsecond)

	agent.Send(protocol.AssignmentEvent{Type: protocol.TypeAccepted, Assignment: assign.Assignment, Fence: assign.Fence, Sandbox: "ready", At: delivered})
	agent.Send(protocol.AssignmentEvent{Type: protocol.TypeStarted, Assignment: assign.Assignment, Fence: assign.Fence, At: delivered.Add(time.Millisecond)})
	exit := 0
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
	finished := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })

	require.NotNil(t, finished.Stages.SlotGranted, "the queue ends when its agent is taken")
	require.Equal(t, delivered, finished.Stages.Delivered.UTC())
	require.NotNil(t, finished.Stages.Reported)
	var stages []model.Stage
	for _, stage := range finished.StageDurations() {
		stages = append(stages, stage.Stage)
	}
	require.Equal(t, []model.Stage{
		model.StageIntake, model.StageQueue, model.StageAssign, model.StageDeliver, model.StageReport, model.StageRecord, model.StageTimeToVerdict,
	}, stages)
	require.Eventually(t, func() bool {
		launch := agentMetric(t, application, "builder_runs_launch_seconds", map[string]string{"sandbox": "ready"})
		return launch != nil && launch.GetHistogram().GetSampleCount() == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.InDelta(t, 1, agentMetric(t, application, "builder_assignments_total", map[string]string{"outcome": "sent"}).GetCounter().GetValue(), 0)
	stage := agentMetric(t, application, "builder_runs_stage_duration_seconds", map[string]string{"stage": "deliver"})
	require.NotNil(t, stage)
	require.Equal(t, uint64(1), stage.GetHistogram().GetSampleCount())
}

// A run the leader gives up is counted by its reason (B85).
func TestARunGivenUpIsCountedByItsReason(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentAfterFunc: afterFunc})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	require.NoError(t, agent.Connection.Close())
	awaitTimer(t, armed, isGrace).work()
	endedWith(t, application, assign.Assignment, model.SummaryLostAgent)

	require.InDelta(t, 1, agentMetric(t, application, "builder_runs_lost_total", map[string]string{"reason": "lost_agent"}).GetCounter().GetValue(), 0)
}
