package service_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// Another hand finishes a run this server executes, here played by a second dispatcher's startup
// reconciliation; under B81 that hand is its stated limit, a forbidden copy of the installation
// writing for up to 10 s, never a second server. The execution stops as at a cancel, but writes
// neither stages nor a verdict and counts as ended_elsewhere, never as cancelled (B66).
func TestAnExecutionWhoseRunAnotherServerFinishedEndsElsewhere(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("working\n", started))
	run := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")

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
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))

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
			require.Nil(t, ended.Stages.LogBytes, "this execution's stages are not in the record")
			require.Nil(t, ended.Stages.CommandEnded)
			require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(id), "outcome.json"), "nothing kept for the record")
		})
	}
}

// finishedRunOf answers a run of the application that was started and then finished by another
// hand, its outcome directory made, as an execution that is about to write its verdict sees it.
func finishedRunOf(t *testing.T, application *testapplication.Application) *model.Run {
	t.Helper()
	_, commit := project(t, application)
	id := requestRef(t, application, commit)
	queued, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	_, err = application.Runs.Start(t.Context(), id, model.Start{
		ImageDigest: "sha256:" + strings.Repeat("d", 64), Tree: queued.Tree, WorkspaceCommit: commit, ExecutionPolicy: application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	_, err = application.Runs.Finish(t.Context(), id, model.Errored(model.SummaryServerRestarted), model.Stages{})
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(application.Execution.Logs.Directory(id), 0o750))
	return queued
}

// A read of the end that fails takes the end for a cancel and says so on the execution's event
// (LOG-002): the stage write's guard changes nothing on the finished run, and the file goes.
func TestAFailedReadOfAnEndIsTakenForACancelAndSaysSo(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	run := finishedRunOf(t, application)
	application.Execution.Executions.OnEndRead(func(context.Context, uuid.UUID) (*model.Run, error) {
		return nil, errors.New("the record is away")
	})
	we := wideevent.Begin(application.Events, "test.finish")
	we.UUID("run.id", run.ID)

	label := application.Execution.Executions.Finish(wideevent.NewContext(t.Context(), we), t.Context(), run, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	we.Emit()

	require.Equal(t, "cancelled", label)
	event := application.Events.AwaitFields(t, map[string]string{"name": "test.finish", "run.id": run.ID.String()})
	require.Contains(t, fmt.Sprint(event), "the record is away", "%v", event)
	require.Equal(t, true, event["degraded"])
	ended, err := application.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Nil(t, ended.Stages.LogBytes, "the guarded stage write changed nothing")
	require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(run.ID), "outcome.json"))
}

// The change feed tells the finish while the read of the end fails: the cause it gave decides,
// not the failed read (B66).
func TestAFinishToldDuringAFailedReadOfTheEndDecides(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	run := finishedRunOf(t, application)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	application.Execution.Executions.OnEndRead(func(context.Context, uuid.UUID) (*model.Run, error) {
		cancel(service.EndedCause(model.RunStateFinished)) // the feed's word arrives during the read
		return nil, errors.New("the record is away")
	})

	label := application.Execution.Executions.Finish(ctx, t.Context(), run, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})

	require.Equal(t, "ended_elsewhere", label)
}

// A run another hand finished between the execution's read and its start: the start conflicts,
// and the execution ends elsewhere, counted so, with none of its stages in the record.
func TestARunFinishedBeforeItsStartEndsElsewhere(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	id := requestRef(t, application, commit)
	application.Execution.Sandboxes.OnCreate(func(model.Job) {
		_, err := application.Runs.Finish(context.WithoutCancel(t.Context()), id, model.Errored(model.SummaryServerRestarted), model.Stages{})
		require.NoError(t, err)
	})

	application.Execution.Executions.Execute(t.Context(), id)

	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": id.String(), "run.verdict": "ended_elsewhere"})
	ended, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State)
	require.Nil(t, ended.Stages.SandboxCreated, "this execution's stages are not in the record")
	require.Nil(t, ended.StartedAt, "it never started")
	require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(id), "outcome.json"), "nothing kept for the record")
	elsewhere := labelled(metricFamily(t, application.Execution.Metrics, "builder_runs_finished_total"), map[string]string{"kind": "check", "verdict": "ended_elsewhere"})
	require.NotNil(t, elsewhere)
	require.InDelta(t, 1, elsewhere.GetCounter().GetValue(), 0)
}
