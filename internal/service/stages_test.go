package service_test

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// metricFamily is the family of that name the registry gathers, or fails the test.
func metricFamily(t *testing.T, registry *prometheus.Registry, name string) *dto.MetricFamily {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return family
		}
	}
	t.Fatalf("no metric %s", name)
	return nil
}

// labelled answers the metric of the family whose labels are exactly these, or nil.
func labelled(family *dto.MetricFamily, labels map[string]string) *dto.Metric {
	for _, metric := range family.GetMetric() {
		matched := len(metric.GetLabel()) == len(labels)
		for _, label := range metric.GetLabel() {
			matched = matched && labels[label.GetName()] == label.GetValue()
		}
		if matched {
			return metric
		}
	}
	return nil
}

func TestAnExecutedRunRecordsItsStagesInOrder(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictGreen, run.Verdict)

	stages := run.Stages
	ordered := []*time.Time{
		&run.CreatedAt, run.QueuedAt, stages.SlotGranted, stages.CheckoutBegan, stages.CheckoutEnded, stages.SandboxCreated,
		run.StartedAt, stages.CommandStarted, stages.CommandEnded, stages.SandboxRemoved, run.FinishedAt,
	}
	for index := 1; index < len(ordered); index++ {
		require.NotNil(t, ordered[index], "boundary %d", index)
		require.False(t, ordered[index].Before(*ordered[index-1]), "boundary %d before %d (B8)", index, index-1)
	}
	require.Positive(t, *stages.CheckoutFiles)
	require.Positive(t, *stages.CheckoutBytes)
	require.Equal(t, int64(len("ok\n")), *stages.LogBytes, "the log's size")
	require.Nil(t, stages.PushBegan, "a run with its commit was never pushed")
	require.Nil(t, stages.ImageReady, "the test's runtime reports no steps of its creation; events covers them")
	require.Equal(t, "test", run.ServerVersion)

	execution := application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.ID.String()})
	recorded, ok := execution["run"].(map[string]any)["stage"].(map[string]any)
	require.True(t, ok, "the execution's wide event carries the stage durations (LOG-005)")
	for _, stage := range []model.Stage{model.StageQueue, model.StageCheckout, model.StageCommand, model.StageTimeToVerdict} {
		require.Contains(t, recorded, string(stage))
	}

	metrics := application.Execution.Metrics
	finished := labelled(metricFamily(t, metrics, "builder_runs_finished_total"), map[string]string{"project": "builder", "kind": "check", "verdict": "green"})
	require.NotNil(t, finished)
	require.InDelta(t, 1, finished.GetCounter().GetValue(), 0)
	command := labelled(metricFamily(t, metrics, "builder_runs_stage_duration_seconds"), map[string]string{"stage": "command"})
	require.NotNil(t, command)
	require.Equal(t, uint64(1), command.GetHistogram().GetSampleCount())
	require.Equal(t, uint64(1), metricFamily(t, metrics, "builder_runs_log_bytes").GetMetric()[0].GetHistogram().GetSampleCount())
	problems, err := testutil.GatherAndLint(metrics)
	require.NoError(t, err)
	require.Empty(t, problems)
}

func TestAnErroredRunCountsItsSandboxFailure(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	application.Execution.Sandboxes.FailCreate(model.ErrImageMissing)
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.NotNil(t, run.Stages.SandboxRemoved, "an errored run records the stages it passed")
	require.Nil(t, run.Stages.CommandStarted)
	failures := labelled(metricFamily(t, application.Execution.Metrics, "builder_sandbox_failures_total"), map[string]string{"class": "image_missing"})
	require.NotNil(t, failures)
	require.InDelta(t, 1, failures.GetCounter().GetValue(), 0)
}

func TestTheSlotGaugesFollowTheRuns(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	started, release := make(chan struct{}), make(chan struct{})
	application.Execution.Sandboxes.SetScript(func(context.Context, model.Job, io.Writer) model.Termination {
		close(started)
		<-release
		return model.Termination{Kind: model.TerminationExited}
	})
	gauge := func(name string) float64 {
		return metricFamily(t, application.Execution.Metrics, name).GetMetric()[0].GetGauge().GetValue()
	}
	run := requestRef(t, application, commit)
	<-started
	require.InDelta(t, 1, gauge("builder_runs_executing"), 0, "the running run holds a slot")
	require.InDelta(t, 4, gauge("builder_runs_slots"), 0)
	require.InDelta(t, 0, gauge("builder_runs_waiting_for_slot"), 0)
	close(release)
	awaitExecution(t, application, run)
}
