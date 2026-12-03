package model_test

import (
	"testing"
	"time"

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
		CreatedAt: base, QueuedAt: at(base, 3), FinishedAt: at(base, 30),
		Stages: model.Stages{
			PushBegan: at(base, 1), PushReceived: at(base, 2), SlotGranted: at(base, 5), CheckoutBegan: at(base, 5), CheckoutEnded: at(base, 7),
			SandboxCreated: at(base, 9), CommandStarted: at(base, 10), CommandEnded: at(base, 25), SandboxRemoved: at(base, 28),
		},
	}
	durations := finished.StageDurations()
	stages := make([]model.Stage, 0, len(durations))
	byStage := map[model.Stage]time.Duration{}
	for _, duration := range durations {
		stages = append(stages, duration.Stage)
		byStage[duration.Stage] = duration.Duration
	}
	require.Equal(t, model.AllStages(), stages, "every stage, in the order a run passes them")
	require.Equal(t, map[model.Stage]time.Duration{
		model.StagePush: time.Second, model.StageIntake: time.Second, model.StageQueue: 2 * time.Second, model.StageCheckout: 2 * time.Second,
		model.StageCreate: 2 * time.Second, model.StageLaunch: time.Second, model.StageCommand: 15 * time.Second,
		model.StageRemove: 3 * time.Second, model.StageRecord: 2 * time.Second, model.StageTimeToVerdict: 30 * time.Second,
	}, byStage)

	cancelled := model.Run{CreatedAt: base, QueuedAt: at(base, 3), Stages: model.Stages{SlotGranted: at(base, 2)}}
	require.Equal(t, []model.StageDuration{{Stage: model.StageQueue, Duration: 0}}, cancelled.StageDurations(),
		"a stage whose ends two clocks put in the wrong order is zero, and a run without a verdict has no time to verdict")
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
