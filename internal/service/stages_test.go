package service_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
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
	require.NotNil(t, stages.ImageReady, "the image's step is the executor's own, before the caches (B70)")
	require.False(t, stages.ImageReady.Before(*stages.SandboxPrepared), "the image after the sandbox's preparation (B8)")
	require.False(t, stages.SandboxCreated.Before(*stages.ImageReady), "the sandbox after its image (B8)")
	require.Equal(t, "test", run.ServerVersion)

	execution := application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.ID.String()})
	recorded, ok := execution["run"].(map[string]any)["stage"].(map[string]any)
	require.True(t, ok, "the execution's wide event carries the stage durations (LOG-005)")
	for _, stage := range []model.Stage{model.StageQueue, model.StageCheckout, model.StageCommand, model.StageTimeToVerdict} {
		require.Contains(t, recorded, string(stage))
	}

	metrics := application.Execution.Metrics
	finished := labelled(metricFamily(t, metrics, "builder_runs_finished_total"), map[string]string{"kind": "check", "verdict": "green"})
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

func TestAFailedSandboxCreationKeepsTheStepsItMeasured(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	application.Execution.Sandboxes.FailCreateAfter(errors.New("the network could not be created"), model.Sandbox{ImageReady: time.Now()})
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.NotNil(t, run.Stages.ImageReady, "the image's step counts, though the creation failed after it (B8)")
	require.Nil(t, run.Stages.NetworkCreated)
	require.Nil(t, run.Stages.SandboxCreated)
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
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	require.InDelta(t, 1, gauge("builder_runs_executing"), 0, "the running run holds a slot")
	require.InDelta(t, 4, gauge("builder_runs_slots"), 0)
	require.InDelta(t, 0, gauge("builder_runs_waiting_for_slot"), 0)
	close(release)
	awaitExecution(t, application, run)
}

func TestACancelledRunKeepsTheStagesItPassed(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("working\n", started))
	run := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	cancelled := awaitExecution(t, application, run)
	require.Equal(t, model.RunStateCancelled, cancelled.State, "the measurements change no state (B62)")
	require.Empty(t, cancelled.Verdict)
	stages := cancelled.Stages
	require.NotNil(t, stages.CommandStarted, "the stages before the cancel are kept (B8)")
	require.NotNil(t, stages.CommandEnded)
	require.NotNil(t, stages.SandboxRemoved)
	require.Equal(t, int64(len("working\n")), *stages.LogBytes)
	require.False(t, stages.SandboxRemoved.Before(*stages.CommandStarted))
}

func TestACancelThatWinsAgainstTheVerdictKeepsTheStages(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	application.Execution.Sandboxes.SetScript(func(_ context.Context, job model.Job, log io.Writer) model.Termination {
		_, _ = io.WriteString(log, "done\n") // the runlog writer fails only when closed
		_, err := application.Runs.Cancel(asAdmin(t, application), job.Run)
		assert.NoError(t, err)
		return model.Termination{Kind: model.TerminationExited} // the command ended: the verdict loses to the cancel
	})
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.RunStateCancelled, run.State)
	require.NotNil(t, run.Stages.CommandEnded, "the stages go beside the cancel that won (B8, B62)")
	require.NotNil(t, run.Stages.SandboxRemoved)
	require.Equal(t, int64(len("done\n")), *run.Stages.LogBytes)
}

func TestTheBacklogGaugesShowASaturatedServer(t *testing.T) {
	t.Parallel()
	changes := make(chan struct{}, 1)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Slots: 1, SlotsChanged: func() {
		select {
		case changes <- struct{}{}:
		default: // one pending wake-up says it all
		}
	}})
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 2)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("", started))
	gauge := func(name string) float64 {
		return metricFamily(t, application.Execution.Metrics, name).GetMetric()[0].GetGauge().GetValue()
	}
	first := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	requestRef(t, application, commit)
	// The scheduler announces the run that joins its queue, after the lookup of its answer (B74).
	bound := time.After(30 * time.Second)
	for gauge("builder_runs_waiting_for_slot") != 1 {
		select {
		case <-changes:
		case <-bound:
			t.Fatal("the second run never waited for a slot")
		}
	}
	require.InDelta(t, 1, gauge("builder_runs_executing"), 0, "every slot taken")
	require.InDelta(t, 1, gauge("builder_runs_slots"), 0)

	_, err := application.Runs.Cancel(asAdmin(t, application), first)
	require.NoError(t, err)
	second := testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	require.NotEqual(t, first, second, "the freed slot went to the waiting run")
	require.InDelta(t, 0, gauge("builder_runs_waiting_for_slot"), 0, "the backlog is gone")
	require.InDelta(t, 1, gauge("builder_runs_executing"), 0)
}

// A cancelled run's stages outlast a record that stays down past the execution's budget: they
// wait in the run's outcome file, and the next start writes them through the guarded update (B8).
func TestTheStagesOfACancelOutlastAnOutageAndARestart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	broken, pool := testapplication.NewRepositories(t, postgres)
	pool.Close() // the record is down: every write fails
	brokenRuns, err := service.NewRunService(&service.RunServiceOptions{RunRepository: broken.Runs, Pins: pinsNothing{}, Trees: unusedTrees{}, TreeBounds: testBounds})
	require.NoError(t, err)
	stopping, err := service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: brokenRuns, Remote: application.Execution.Remote, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		DataDirectory: application.Execution.DataDirectory, ExecutionPolicy: application.Execution.Policy, Emitter: application.Events,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	directory := application.Execution.Logs.Directory(run)
	require.NoError(t, os.MkdirAll(directory, 0o750))
	commandEnded, removed := time.Now(), time.Now()
	stages := model.Stages{CommandEnded: &commandEnded, SandboxRemoved: &removed, LogBytes: new(int64(42))}
	budget, stop := context.WithTimeout(t.Context(), 200*time.Millisecond) // the server stops before the record is back
	defer stop()

	stopping.RecordCancelledStages(budget, run, stages)
	require.FileExists(t, filepath.Join(directory, "outcome.json"), "the stages the record refused stay in the file")
	cancelled, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Nil(t, cancelled.Stages.LogBytes)

	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{ // the next start, the record back
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{},
		AnswerService: application.Execution.Answers, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	application.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile", "reconcile.kept_stages": "1"})
	cancel()
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))
	cancelled, err = application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, cancelled.State)
	require.Equal(t, int64(42), *cancelled.Stages.LogBytes, "the stages arrived beside the cancel")
	require.NotNil(t, cancelled.Stages.CommandEnded)
	require.NoFileExists(t, filepath.Join(directory, "outcome.json"), "and the file went once the record had them")
}

// A stopped server left an outcome file of a cancelled run, unsynced, in either form: the verdict
// with the stages (the cancel won, and the server stopped before the file became the stages-only
// form) or the stages-only form (the record refused them). At the next start the record refuses
// the stages once: the file is synced, stays pending, and the change feed's return writes its
// stages (B8, B66).
func TestTheStagesOfAKeptFileOfACancelledRunArriveAfterARefusal(t *testing.T) {
	t.Parallel()
	for name, keep := range map[string]func(*service.ExecutionService, uuid.UUID, model.Stages) error{
		"verdict": func(executions *service.ExecutionService, run uuid.UUID, stages model.Stages) error {
			return executions.KeepVerdict(run, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, stages)
		},
		"stages only": (*service.ExecutionService).KeepStages,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			_, commit := project(t, application)
			run := requestRef(t, application, commit)
			directory := application.Execution.Logs.Directory(run)
			require.NoError(t, os.MkdirAll(directory, 0o750))
			ended := time.Now()
			require.NoError(t, keep(application.Execution.Executions, run, model.Stages{CommandEnded: &ended, LogBytes: new(int64(7))}))
			_, err := application.Runs.Cancel(asAdmin(t, application), run)
			require.NoError(t, err)
			_, err = application.Pool.Exec(t.Context(), "CREATE FUNCTION test_refuse_stages() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$")
			require.NoError(t, err)
			_, err = application.Pool.Exec(t.Context(), fmt.Sprintf("CREATE TRIGGER refuse BEFORE UPDATE ON runs FOR EACH ROW WHEN (OLD.id = '%s') EXECUTE FUNCTION test_refuse_stages()", run))
			require.NoError(t, err)
			var synced atomic.Int32
			application.Execution.Executions.OnSync(func(path string) {
				if path == directory {
					synced.Add(1)
				}
			})

			dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{ // the next start
				RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
				Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{},
				AnswerService: application.Execution.Answers, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour,
				Registerer: prometheus.NewRegistry(),
			})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			stopped := make(chan error, 1)
			go func() { stopped <- dispatcher.Run(ctx) }()
			application.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile"})
			cancel()
			require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))
			require.FileExists(t, filepath.Join(directory, "outcome.json"), "refused: the file stays")
			require.Positive(t, synced.Load(), "and is synced: it carries the stages over a crash of the machine")

			_, err = application.Pool.Exec(t.Context(), "DROP TRIGGER refuse ON runs")
			require.NoError(t, err)
			application.Execution.Executions.SettleCancelled(t.Context()) // the change feed is back
			cancelled, err := application.Runs.ByID(t.Context(), run)
			require.NoError(t, err)
			require.Equal(t, model.RunStateCancelled, cancelled.State)
			require.Equal(t, int64(7), *cancelled.Stages.LogBytes, "the kept stages arrived beside the cancel")
			require.NotNil(t, cancelled.Stages.CommandEnded)
			require.NoFileExists(t, filepath.Join(directory, "outcome.json"))
		})
	}
}

// Stages a cancel left pending are settled beside the executions, never on their way: a verdict
// is out while the settling still waits for the record, and the settling ends once the record
// answers (B8).
func TestAVerdictNeverWaitsForPendingStages(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("working\n", started))
	cancelled := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	_, err := application.Runs.Cancel(asAdmin(t, application), cancelled)
	require.NoError(t, err)
	awaitExecution(t, application, cancelled)
	application.Execution.Sandboxes.SetScript(nil)
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET log_bytes = NULL WHERE id = $1", cancelled) // a stage the record lacks
	require.NoError(t, err)
	// The record stalls on the cancelled run's row before its stages are pending: the change the
	// UPDATE above sends asks for a settling too, and one that ran before the lock would write them.
	holder, err := application.Pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = holder.Exec(t.Context(), "SELECT FROM runs WHERE id = $1 FOR UPDATE", cancelled)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Executions.KeepPendingStages(cancelled, model.Stages{LogBytes: new(int64(1))}))

	began := time.Now()
	judged := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictGreen, judged.Verdict)
	require.Less(t, time.Since(began), 5*time.Second, "out without waiting for the stalled write's bound (10 s)")
	require.FileExists(t, filepath.Join(application.Execution.Logs.Directory(cancelled), "outcome.json"), "still pending")

	require.NoError(t, holder.Commit(t.Context()))
	application.Events.AwaitFields(t, map[string]string{"name": "run.settle_stages", "outcome": "success"})
	require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(cancelled), "outcome.json"), "settled once the record answered")
	settled, err := application.Runs.ByID(t.Context(), cancelled)
	require.NoError(t, err)
	require.Equal(t, int64(1), *settled.Stages.LogBytes)
}

// A request for a settling that comes the moment the last one went idle starts the next: none is
// lost between a settling's last look for more work and its end (B8).
func TestARequestAsTheSettlingGoesIdleStartsTheNext(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{},
		AnswerService: application.Execution.Answers, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	keep := func() {
		run := uuid.Must(uuid.NewV7())
		require.NoError(t, os.MkdirAll(application.Execution.Logs.Directory(run), 0o750))
		require.NoError(t, application.Execution.Executions.KeepPendingStages(run, model.Stages{LogBytes: new(int64(1))}))
	}
	var first sync.Once
	dispatcher.OnSettledIdle(func() {
		first.Do(func() {
			keep() // stages that became pending as the first settling ended
			dispatcher.SettleStages(t.Context())
		})
	})
	keep()

	dispatcher.SettleStages(t.Context())
	application.Events.AwaitCount(t, "name", "run.settle_stages", 2)
	dispatcher.Stop()
}

// A kept file whose stages the record refuses and whose sync fails says so on the settling's own
// event, the unit of work that met it (LOG-001).
func TestAFailedSyncOfAKeptFileIsOnTheSettlingsEvent(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(application.Execution.Logs.Directory(run), 0o750))
	require.NoError(t, application.Execution.Executions.KeepPendingStages(run, model.Stages{LogBytes: new(int64(1))}))
	_, err = application.Pool.Exec(t.Context(), "CREATE FUNCTION test_refuse_stages() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$")
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), fmt.Sprintf("CREATE TRIGGER refuse BEFORE UPDATE ON runs FOR EACH ROW WHEN (OLD.id = '%s') EXECUTE FUNCTION test_refuse_stages()", run))
	require.NoError(t, err)
	application.Execution.Executions.FailSyncs(errors.New("the disk is gone"))

	application.Execution.Executions.SettleCancelled(t.Context())
	settling := application.Events.AwaitFields(t, map[string]string{"name": "run.settle_stages"})
	require.Contains(t, fmt.Sprint(settling), "the disk is gone", "%v", settling)
}

// A run without the totals of its tree (from before W8c) is counted when it executes (B92): its
// checkout records the files and bytes of that count (B8).
func TestARunCountedAtItsExecutionRecordsItsCheckoutsSize(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET tree_files = NULL, tree_bytes = NULL, tree_submodules = NULL WHERE id = $1", run)
	require.NoError(t, err)

	application.Execution.Executions.Execute(t.Context(), run)
	executed, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, executed.Verdict)
	require.Nil(t, executed.TreeTotals, "the execution's count is no intake's")
	require.NotNil(t, executed.Stages.CheckoutFiles, "the files the execution counted")
	require.Positive(t, *executed.Stages.CheckoutFiles)
	require.Positive(t, *executed.Stages.CheckoutBytes)
}
