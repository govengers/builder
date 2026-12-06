package model_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func at(base time.Time, seconds int) *time.Time {
	return new(base.Add(time.Duration(seconds) * time.Second))
}

func TestStagesWith(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	pushed := model.Stages{PushBegan: at(base, 0), PushReceived: at(base, 1), PackBytes: new(int64(100))}
	launched := model.Stages{SlotGranted: at(base, 2), CheckoutBegan: at(base, 3), CheckoutFiles: new(int64(7))}
	merged := pushed.With(launched)
	require.Equal(t, pushed.PushBegan, merged.PushBegan, "a field later leaves unset stays")
	require.Equal(t, launched.SlotGranted, merged.SlotGranted)
	require.Equal(t, int64(7), *merged.CheckoutFiles)
	require.Nil(t, pushed.SlotGranted, "the stages it was called on stay as they are")
	overwritten := merged.With(model.Stages{PackBytes: new(int64(200))})
	require.Equal(t, int64(200), *overwritten.PackBytes)
}

func TestStageDurations(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	finished := model.Run{
		CreatedAt: base, QueuedAt: at(base, 3), StartedAt: at(base, 13), FinishedAt: at(base, 40),
		Stages: model.Stages{
			PushBegan: at(base, 1), PushReceived: at(base, 2), SlotGranted: at(base, 5), CheckoutBegan: at(base, 6), CheckoutEnded: at(base, 7),
			SandboxPrepared: at(base, 8), ImageReady: at(base, 9), NetworkCreated: at(base, 10), ContainerCreated: at(base, 11),
			SandboxCreated: at(base, 12), CommandStarted: at(base, 14), CommandEnded: at(base, 30), SandboxRemoved: at(base, 35),
		},
	}
	durations := finished.StageDurations()
	stages := make([]model.Stage, 0, len(durations))
	byStage := map[model.Stage]time.Duration{}
	for _, duration := range durations {
		stages = append(stages, duration.Stage)
		byStage[duration.Stage] = duration.Duration
	}
	agentStages := []model.Stage{
		model.StageAssign, model.StageDeliver, model.StageFetch, model.StageClaim, model.StageFixtures, model.StageApply, model.StageHandoff,
		model.StageCollect, model.StageReport,
	}
	require.Equal(t, slices.DeleteFunc(model.AllStages(), func(stage model.Stage) bool { return slices.Contains(agentStages, stage) }), stages,
		"every stage of a run of M1, in the order a run passes them")
	require.Equal(t, map[model.Stage]time.Duration{
		model.StageRequest: time.Second, model.StagePush: time.Second, model.StageIntake: time.Second, model.StageQueue: 2 * time.Second,
		model.StageSlot: time.Second, model.StageCheckout: time.Second, model.StagePrepare: time.Second, model.StageImage: time.Second,
		model.StageNetwork: time.Second, model.StageContainer: time.Second, model.StageEvents: time.Second, model.StageStart: time.Second,
		model.StageLaunch: time.Second, model.StageCommand: 16 * time.Second, model.StageRemove: 5 * time.Second, model.StageRecord: 5 * time.Second,
		model.StageTimeToVerdict: 40 * time.Second,
	}, byStage)
	var sum time.Duration
	for _, duration := range durations[:len(durations)-1] {
		sum += duration.Duration
	}
	require.Equal(t, byStage[model.StageTimeToVerdict], sum, "the stages add up to the time to verdict")

	withRef := model.Run{CreatedAt: base, QueuedAt: at(base, 2), FinishedAt: at(base, 9), Stages: model.Stages{SlotGranted: at(base, 4), SandboxCreated: at(base, 7)}}
	require.Equal(t, []model.StageDuration{
		{Stage: model.StageIntake, Duration: 2 * time.Second},
		{Stage: model.StageQueue, Duration: 2 * time.Second},
		{Stage: model.StageEvents, Duration: 3 * time.Second},
		{Stage: model.StageRecord, Duration: 2 * time.Second},
		{Stage: model.StageTimeToVerdict, Duration: 9 * time.Second},
	}, withRef.StageDurations(), "a boundary the run skipped or a runtime did not report adds its time to the next stage")

	skewed := model.Run{CreatedAt: base, QueuedAt: at(base, 3), Stages: model.Stages{SlotGranted: at(base, 2)}}
	require.Equal(t, []model.StageDuration{{Stage: model.StageIntake, Duration: 3 * time.Second}, {Stage: model.StageQueue, Duration: 0}}, skewed.StageDurations(),
		"a stage whose ends two clocks put in the wrong order is zero, and a run without a verdict has no time to verdict")
}

// An agent's run passes the agent's stages: the queue to its agent taken, the assignment's commit,
// the agent's receipt of the assign and the leader's receipt of the verdict (B99).
func TestTheStagesOfAnAgentsRun(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	agent := uuid.New()
	run := model.Run{
		CreatedAt: base, QueuedAt: at(base, 3), StartedAt: at(base, 5), FinishedAt: at(base, 30), AgentID: &agent,
		Stages: model.Stages{PushBegan: at(base, 1), PushReceived: at(base, 2), SlotGranted: at(base, 4), Delivered: at(base, 6), Reported: at(base, 29)},
	}
	require.Equal(t, []model.StageDuration{
		{Stage: model.StageRequest, Duration: time.Second},
		{Stage: model.StagePush, Duration: time.Second},
		{Stage: model.StageIntake, Duration: time.Second},
		{Stage: model.StageQueue, Duration: time.Second},
		{Stage: model.StageAssign, Duration: time.Second},
		{Stage: model.StageDeliver, Duration: time.Second},
		{Stage: model.StageReport, Duration: 23 * time.Second},
		{Stage: model.StageRecord, Duration: time.Second},
		{Stage: model.StageTimeToVerdict, Duration: 30 * time.Second},
	}, run.StageDurations())
}

func TestPercentile(t *testing.T) {
	t.Parallel()
	require.Nil(t, model.Percentile(nil, 0.5))
	durations := []time.Duration{5 * time.Second, time.Second, 3 * time.Second, 2 * time.Second, 4 * time.Second}
	require.Equal(t, 3*time.Second, *model.Percentile(durations, 0.5))
	require.Equal(t, 5*time.Second, *model.Percentile(durations, 0.9))
	require.Equal(t, time.Second, *model.Percentile(durations, 0))
	require.Equal(t, 5*time.Second, durations[0], "the caller's durations stay in their order")
}

// An agent's own stages, as it sent them, come between deliver and report, in B99's order; report
// keeps what is left of the leader's span; the stages inside claim are its own list (B99).
func TestTheAgentsOwnStagesComeBetweenDeliverAndReport(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	agent := uuid.New()
	reported, err := model.ParseAgentStages([]byte(`{"fetch":1000,"claim":4000,"image":20,"checkout":900,"handoff":10,"command":12000,"collect":5,"later":7}`))
	require.NoError(t, err)
	run := model.Run{
		CreatedAt: base, QueuedAt: at(base, 3), StartedAt: at(base, 5), FinishedAt: at(base, 30), AgentID: &agent,
		Stages: model.Stages{PushBegan: at(base, 1), PushReceived: at(base, 2), SlotGranted: at(base, 4), Delivered: at(base, 6), Reported: at(base, 29), Agent: reported},
	}
	require.Equal(t, []model.StageDuration{
		{Stage: model.StageRequest, Duration: time.Second},
		{Stage: model.StagePush, Duration: time.Second},
		{Stage: model.StageIntake, Duration: time.Second},
		{Stage: model.StageQueue, Duration: time.Second},
		{Stage: model.StageAssign, Duration: time.Second},
		{Stage: model.StageDeliver, Duration: time.Second},
		{Stage: model.StageFetch, Duration: time.Second},
		{Stage: model.StageClaim, Duration: 4 * time.Second},
		{Stage: model.StageHandoff, Duration: 10 * time.Millisecond},
		{Stage: model.StageCommand, Duration: 12 * time.Second},
		{Stage: model.StageCollect, Duration: 5 * time.Millisecond},
		{Stage: model.StageReport, Duration: 23*time.Second - 17015*time.Millisecond},
		{Stage: model.StageRecord, Duration: time.Second},
		{Stage: model.StageTimeToVerdict, Duration: 30 * time.Second},
	}, run.StageDurations())
	require.Equal(t, []model.StageDuration{
		{Stage: model.StageImage, Duration: 20 * time.Millisecond}, {Stage: model.StageCheckout, Duration: 900 * time.Millisecond},
	}, run.AgentInnerStages())

	// Inside a claim the leader clamped, the inner stages are capped at what is left of it.
	long, err := model.ParseAgentStages([]byte(`{"claim":10,"image":86400000,"network":5,"command":5}`))
	require.NoError(t, err)
	short := model.Run{
		CreatedAt: base, QueuedAt: at(base, 1), StartedAt: at(base, 1), FinishedAt: at(base, 2), AgentID: &agent,
		Stages: model.Stages{SlotGranted: at(base, 1), Delivered: at(base, 1), Reported: at(base, 2), Agent: long},
	}
	require.Equal(t, []model.StageDuration{
		{Stage: model.StageImage, Duration: 10 * time.Millisecond}, {Stage: model.StageNetwork, Duration: 0},
	}, short.AgentInnerStages(), "a 24 h image on a short run stays within claim's 10 ms")
	short.Stages.Agent = model.AgentStages{model.StageImage: time.Second}
	require.Empty(t, short.AgentInnerStages(), "no claim, no inner stages")

	_, err = model.ParseAgentStages([]byte(`{"fetch":-1}`))
	require.Error(t, err, "a negative stage")
	none, err := model.ParseAgentStages([]byte(`null`))
	require.NoError(t, err)
	require.Nil(t, none)
}

// An agent's stages longer than the leader's span from deliver to report are cut to what is left
// of it: record and report keep the leader's clock, never below 0, and the stages sum to the time
// to verdict (B99).
func TestAnAgentsStagesNeverOutrunTheLeadersSpan(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	agent := uuid.New()
	reported, err := model.ParseAgentStages([]byte(`{"fetch":2000,"command":60000,"collect":5}`))
	require.NoError(t, err)
	run := model.Run{
		CreatedAt: base, QueuedAt: at(base, 1), StartedAt: at(base, 2), FinishedAt: at(base, 14), AgentID: &agent,
		Stages: model.Stages{SlotGranted: at(base, 1), Delivered: at(base, 3), Reported: at(base, 13), Agent: reported},
	}
	durations := run.StageDurations()
	byStage := map[model.Stage]time.Duration{}
	var sum time.Duration
	for _, duration := range durations {
		byStage[duration.Stage] = duration.Duration
		if duration.Stage != model.StageTimeToVerdict {
			sum += duration.Duration
		}
	}
	require.Equal(t, 2*time.Second, byStage[model.StageFetch])
	require.Equal(t, 8*time.Second, byStage[model.StageCommand], "cut to what is left of the 10 s span")
	require.Equal(t, time.Duration(0), byStage[model.StageCollect])
	require.Equal(t, time.Duration(0), byStage[model.StageReport])
	require.Equal(t, time.Second, byStage[model.StageRecord], "the leader's own clock")
	require.Equal(t, byStage[model.StageTimeToVerdict], sum, "the stages sum to the time to verdict")
}

// A stage over the ceiling of a day, or one that would overflow a duration, is refused (B61, B99).
func TestAnAgentsStageOverADayIsRefused(t *testing.T) {
	t.Parallel()
	_, err := model.ParseAgentStages([]byte(`{"command":86400001}`))
	require.Error(t, err)
	_, err = model.ParseAgentStages([]byte(`{"command":9220000000000}`))
	require.Error(t, err)
	stages, err := model.ParseAgentStages([]byte(`{"command":86400000}`))
	require.NoError(t, err)
	require.Equal(t, 24*time.Hour, stages[model.StageCommand])
}
