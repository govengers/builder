package service_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// Another server's startup reconciliation finishes a run this server executes (two replicas on
// one database, B66): the execution stops as at a cancel, but writes neither stages nor a verdict
// and counts as ended_elsewhere, never as cancelled.
func TestAnExecutionWhoseRunAnotherServerFinishedEndsElsewhere(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("working\n", started))
	run := requestRef(t, application, commit)
	<-started

	other, err := service.NewDispatcher(&service.DispatcherOptions{ // the other server's start
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		ChangeFeed: silentFeed{}, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- other.Run(ctx) }()
	application.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile", "outcome": "success", "reconcile.running_finished": "1"})
	stop()
	require.NoError(t, <-stopped)

	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String(), "run.verdict": "ended_elsewhere"})
	finished, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, finished.State, "the other server's end stands")
	require.Equal(t, model.SummaryServerRestarted, finished.Summary)
	require.Nil(t, finished.Stages.CommandEnded, "this execution wrote none of its stages")
	require.Nil(t, finished.Stages.LogBytes)
	require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(run), "outcome.json"))
	family := metricFamily(t, application.Execution.Metrics, "builder_runs_finished_total")
	require.Nil(t, labelled(family, map[string]string{"kind": "check", "verdict": "cancelled"}), "never a cancel")
	elsewhere := labelled(family, map[string]string{"kind": "check", "verdict": "ended_elsewhere"})
	require.NotNil(t, elsewhere)
	require.InDelta(t, 1, elsewhere.GetCounter().GetValue(), 0)
}

// A verdict whose write meets a run that ended before the change feed said so tells the two
// ends apart by one read: finished by another hand, nothing is written and the label says so;
// cancelled, the stages go beside the cancel (B8, B62, B66).
func TestAVerdictThatMeetsAnUnannouncedEndTellsAFinishFromACancel(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct {
		end   func(t *testing.T, application *testapplication.Application, run uuid.UUID)
		label string
		state model.RunState
	}{
		"finished elsewhere": {
			end: func(t *testing.T, application *testapplication.Application, run uuid.UUID) {
				t.Helper()
				_, err := application.Runs.Finish(t.Context(), run, model.Errored(model.SummaryServerRestarted), model.Stages{})
				require.NoError(t, err)
			},
			label: "ended_elsewhere", state: model.RunStateFinished,
		},
		"cancelled": {
			end: func(t *testing.T, application *testapplication.Application, run uuid.UUID) {
				t.Helper()
				_, err := application.Runs.Cancel(asAdmin(t, application), run)
				require.NoError(t, err)
			},
			label: "cancelled", state: model.RunStateCancelled,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			_, commit := project(t, application)
			id := requestRef(t, application, commit)
			queued, err := application.Runs.ByID(t.Context(), id)
			require.NoError(t, err)
			_, err = application.Runs.Start(t.Context(), id, model.Start{
				ImageDigest: "sha256:" + strings.Repeat("d", 64), Tree: queued.Tree, WorkspaceCommit: commit, ExecutionPolicy: application.Execution.Policy,
			}, model.Stages{})
			require.NoError(t, err)
			testCase.end(t, application, id)
			run, err := application.Runs.ByID(t.Context(), id)
			require.NoError(t, err)
			require.NoError(t, os.MkdirAll(application.Execution.Logs.Directory(id), 0o750))

			label := application.Execution.Executions.Finish(t.Context(), t.Context(), run, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})

			require.Equal(t, testCase.label, label)
			ended, err := application.Runs.ByID(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, testCase.state, ended.State, "the end in the record stands")
			require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(id), "outcome.json"), "nothing kept for the record")
		})
	}
}
