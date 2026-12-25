package service_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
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
	require.Equal(t, "ready", finished.Assignment.SandboxKind, "the sandbox's kind its accepted said, with the verdict")
	require.Equal(t, delivered, finished.Assignment.Delivered.UTC(), "the agent's accepted is the assignment's delivery")
	agent.Send(protocol.Released{Type: protocol.TypeReleased, Assignment: assign.Assignment, Fence: assign.Fence, Sandbox: "sandbox-1"})
	released := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.Assignment.SandboxID != "" })
	require.Equal(t, "sandbox-1", released.Assignment.SandboxID, "its released's sandbox")
	// a second released of it, and one under another fence, change nothing
	agent.Send(protocol.Released{Type: protocol.TypeReleased, Assignment: assign.Assignment, Fence: assign.Fence, Sandbox: "sandbox-2"})
	agent.Send(protocol.Released{Type: protocol.TypeReleased, Assignment: assign.Assignment, Fence: assign.Fence + 1, Sandbox: "sandbox-3"})
	agent.Send(protocol.Released{Type: protocol.TypeReleased, Assignment: uuid.New(), Fence: 1, Sandbox: "sandbox-4"}) // another assignment's: nothing
	// The releases are written one by one in the order they came: once a later run's is in the record,
	// the ones before it were dealt with.
	agent.Capacity(2, 1, assign.Seq)
	later := requestRef(t, application, assign.Commit)
	var next protocol.Assign
	agent.Read(protocol.TypeAssign, &next)
	agent.Send(protocol.Released{Type: protocol.TypeReleased, Assignment: next.Assignment, Fence: next.Fence, Sandbox: "sandbox-5"})
	awaitRun(t, application, later, func(run model.Run) bool { return run.Assignment != nil && run.Assignment.SandboxID == "sandbox-5" })
	require.Equal(t, "sandbox-1", awaitRun(t, application, assign.Assignment, func(model.Run) bool { return true }).Assignment.SandboxID)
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
	require.InDelta(t, 2, agentMetric(t, application, "builder_assignments_total", map[string]string{"outcome": "sent"}).GetCounter().GetValue(), 0) // this run's and the later one's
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

// The stages an agent sends in its `finished` are recorded on the run with its verdict and
// measured, between deliver and report (B99).
func TestAnAgentsOwnStagesAreRecordedWithItsVerdict(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
		Stages: json.RawMessage(`{"fetch":3,"claim":40,"image":19,"handoff":10,"command":1500,"collect":2}`),
	})
	finished := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })

	require.Equal(t, model.AgentStages{
		model.StageFetch: 3 * time.Millisecond, model.StageClaim: 40 * time.Millisecond, model.StageImage: 19 * time.Millisecond,
		model.StageHandoff: 10 * time.Millisecond, model.StageCommand: 1500 * time.Millisecond, model.StageCollect: 2 * time.Millisecond,
	}, finished.Stages.Agent, "read back from the record")
	var stages []model.Stage
	for _, stage := range finished.StageDurations() {
		stages = append(stages, stage.Stage)
	}
	require.Equal(t, []model.Stage{
		model.StageIntake, model.StageQueue, model.StageAssign, model.StageFetch, model.StageClaim, model.StageHandoff, model.StageCommand,
		model.StageCollect, model.StageReport, model.StageRecord, model.StageTimeToVerdict,
	}, stages, "the agent's stages between deliver (not reported here) and report")
	for _, name := range []string{"fetch", "claim", "image", "command"} {
		require.Eventually(t, func() bool {
			stage := agentMetric(t, application, "builder_runs_stage_duration_seconds", map[string]string{"stage": name})
			return stage != nil && stage.GetHistogram().GetSampleCount() == 1
		}, 5*time.Second, 10*time.Millisecond, "the stage %s is measured", name)
	}
	var stagesSum, verdict int64
	require.Eventually(t, func() bool { // the fact's stages sum to its time to verdict, the agent's without a column in report (B99)
		err := application.Pool.QueryRow(t.Context(), `SELECT
			coalesce(request_milliseconds, 0) + coalesce(push_milliseconds, 0) + coalesce(intake_milliseconds, 0) + coalesce(queue_milliseconds, 0)
			+ coalesce(assign_milliseconds, 0) + coalesce(deliver_milliseconds, 0) + coalesce(command_milliseconds, 0)
			+ coalesce(report_milliseconds, 0) + coalesce(record_milliseconds, 0), verdict_milliseconds
			FROM run_facts WHERE run_id = $1`, assign.Assignment).Scan(&stagesSum, &verdict)
		return err == nil
	}, time.Minute, 50*time.Millisecond, "the run's fact is recorded")
	require.InDelta(t, verdict, stagesSum, 9, "no agent stage's time is lost from the fact, but each stage's rounding to whole milliseconds")
}
