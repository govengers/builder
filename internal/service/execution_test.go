package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// project creates the project builder with its check recipe and seeds its repository with a
// commit, which a run requested with that ref executes (B69).
func project(t *testing.T, application *testapplication.Application) (uuid.UUID, string) {
	t.Helper()
	created, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "builder", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(created.ID), commit+":refs/bases/seed")
	return created.ID, commit
}

// requestRef requests a run of a commit and answers it once its intake decided it (B92): queued
// for a commit the repository has.
func requestRef(t *testing.T, application *testapplication.Application, commit string) uuid.UUID {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	return application.AwaitIntake(t, requested.ID).ID
}

// awaitExecution waits for the run's execution to end. Its event comes only at the end, so a
// failure names where the run stood instead: the record's state and the stages it holds, and the
// events from the run's request on.
func awaitExecution(t *testing.T, application *testapplication.Application, run uuid.UUID) *model.Run {
	t.Helper()
	waiting, cancel := context.WithTimeout(t.Context(), testapplication.AwaitDeadline)
	defer cancel()
	if _, found := application.Events.Next(waiting, map[string]string{"name": "run.execute", "run.id": run.String()}); !found {
		recorded, err := readRun(t, application, run)
		if err != nil {
			t.Fatalf("no execution of run %s ended within %s; its record is unreadable: %v; the events:\n%s",
				run, testapplication.AwaitDeadline, err, application.Events.Report(time.Time{}))
		}
		t.Fatalf("no execution of run %s ended within %s; the record holds it %s, stages %s; the events from its request on:\n%s",
			run, testapplication.AwaitDeadline, recorded.State, setStages(recorded.Stages), application.Events.Report(recorded.CreatedAt))
	}
	finished, err := readRun(t, application, run)
	require.NoError(t, err)
	return finished
}

// readRun reads the run within 10 s, so a slow look never outlives the test's bound.
func readRun(t *testing.T, application *testapplication.Application, id uuid.UUID) (*model.Run, error) {
	t.Helper()
	reading, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
	defer cancel()
	return application.Runs.ByID(reading, id)
}

// setStages is the stages a run holds, the set ones only, for a failure's message.
func setStages(stages model.Stages) string {
	encoded, err := json.Marshal(stages)
	if err != nil {
		return err.Error()
	}
	var fields map[string]any
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return err.Error()
	}
	maps.DeleteFunc(fields, func(_ string, value any) bool { return value == nil })
	set, err := json.Marshal(fields)
	if err != nil {
		return err.Error()
	}
	return string(set)
}

func TestTheVerdictComesFromHowTheSandboxEnded(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		script  testapplication.Script
		failure error
		verdict model.Verdict
		summary string
		code    *int
	}{
		{name: "exit 0", script: testapplication.Exits("ok\n", 0), verdict: model.VerdictGreen, code: new(0)},
		{name: "exit 2", script: testapplication.Exits("FAIL\n", 2), verdict: model.VerdictRed, summary: "exit status 2", code: new(2)},
		{name: "timeout", script: testapplication.Ends(model.Termination{Kind: model.TerminationTimedOut, ExitCode: 137}), verdict: model.VerdictRed, summary: "timed out after 600 s"},
		{name: "memory", script: testapplication.Ends(model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137}), verdict: model.VerdictErrored, summary: model.SummaryKilledForMemory},
		{name: "not started", script: testapplication.Ends(model.Termination{Kind: model.TerminationNotStarted, Detail: "exec: just: not found"}), verdict: model.VerdictErrored, summary: "the sandbox did not start: exec: just: not found"},
		{name: "lost", script: testapplication.Ends(model.Termination{Kind: model.TerminationLost, Detail: "the container was removed"}), verdict: model.VerdictErrored, summary: "the sandbox was lost: the container was removed"},
		{name: "missing image", failure: model.ErrImageMissing, verdict: model.VerdictErrored, summary: "the image is missing"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.New(t, postgres)
			_, commit := project(t, application)
			application.Execution.Sandboxes.SetScript(testCase.script)
			if testCase.failure != nil {
				application.Execution.Sandboxes.FailCreate(testCase.failure)
			}
			run := awaitExecution(t, application, requestRef(t, application, commit))
			require.Equal(t, model.RunStateFinished, run.State)
			require.Equal(t, testCase.verdict, run.Verdict)
			require.True(t, strings.HasPrefix(run.Summary, testCase.summary), run.Summary)
			require.Equal(t, testCase.code, run.ExitCode)
			require.Equal(t, testCase.name == "timeout", run.TimedOut)
		})
	}
}

func TestARunOfACommitTheRepositoryLacksIsErrored(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project(t, application)
	run, err := application.Runs.ByID(t.Context(), requestRef(t, application, strings.Repeat("c", 40)))
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, run.State, "errored at its intake, never queued (B69, B92)")
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Equal(t, "the commit is not in the project's repository", run.Summary)
	require.Nil(t, run.QueuedAt)
	require.Empty(t, application.Execution.Sandboxes.Jobs(), "no sandbox for a commit that is not there")
}

func TestARunWithARefRecordsItsDigest(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.Equal(t, testapplication.DigestOf("example.com/sandbox:1"), run.ImageDigest)
}

// asAdmin is a context acting as the bootstrap admin.
func asAdmin(t *testing.T, application *testapplication.Application) context.Context {
	t.Helper()
	key, err := application.Keys.Authenticate(testapplication.Bounded(t), testapplication.AdminKey)
	require.NoError(t, err)
	return auth.WithIdentity(testapplication.Bounded(t), actor.IdentityOf(*key))
}

func TestALaunchThatFindsItsRunCancelledRemovesWhatItCreated(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	var ran atomic.Bool
	application.Execution.Sandboxes.SetScript(func(context.Context, model.Job, io.Writer) model.Termination {
		ran.Store(true)
		return model.Termination{Kind: model.TerminationExited}
	})
	admin := asAdmin(t, application)
	application.Execution.Sandboxes.OnCreate(func(job model.Job) {
		_, err := application.Runs.Cancel(admin, job.Run)
		require.NoError(t, err)
	})
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.RunStateCancelled, run.State, "the cancel won")
	require.Empty(t, run.Verdict)
	require.False(t, ran.Load(), "the sandbox never started")
	require.Contains(t, application.Execution.Sandboxes.Removed(), run.ID)
}

func TestAnExecutionOfARunCancelledBeforeItStartedDoesNothing(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Slots: 1})
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("", started))
	blocking := requestRef(t, application, commit)
	require.Equal(t, blocking, testapplication.Receive(t, started, testapplication.AwaitDeadline, "started"))
	waiting := requestRef(t, application, commit)
	_, err := application.Runs.Cancel(asAdmin(t, application), waiting)
	require.NoError(t, err, "a queued run waiting for a slot is cancelled")

	application.Execution.Executions.Execute(t.Context(), waiting)
	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": waiting.String(), "run.skipped": "no longer queued"})
	require.Len(t, application.Execution.Sandboxes.Jobs(), 1, "the cancelled run got no sandbox")
	_, err = application.Runs.Cancel(asAdmin(t, application), blocking)
	require.NoError(t, err)
	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": blocking.String(), "run.verdict": "cancelled"})
}

// clock arms the dispatcher's deadlines for the test to fire. Like time.AfterFunc's, a stop
// after the work fired does not undo it and answers false: the dispatcher's arm may stop a
// deadline whose work already ran (its expire took the claim), and that work fires again.
type clock struct {
	mutex sync.Mutex
	// armed reports each arm's delay in arming order. A loaded test arms more timers (a failed
	// read's retry, a leftover's removal) than it reads, so the reports queue without bound and
	// an arm never waits for a reader.
	armed   chan time.Duration
	reports []time.Duration
	queued  chan struct{}
	work    []func()
	stopped []bool
	fired   []bool
}

// newClock is a clock whose reporter stops with the test.
func newClock(t *testing.T) *clock {
	timer := &clock{armed: make(chan time.Duration), queued: make(chan struct{}, 1)}
	done := make(chan struct{})
	reported := make(chan struct{})
	go func() {
		defer close(reported)
		timer.report(done)
	}()
	t.Cleanup(func() {
		close(done)
		testapplication.Receive(t, reported, testapplication.AwaitDeadline, "reported")
	})
	return timer
}

// report hands the queued arms to armed one by one until done.
func (c *clock) report(done <-chan struct{}) {
	for {
		c.mutex.Lock()
		if len(c.reports) == 0 {
			c.mutex.Unlock()
			select {
			case <-c.queued:
				continue
			case <-done:
				return
			}
		}
		delay := c.reports[0]
		c.reports = c.reports[1:]
		c.mutex.Unlock()
		select {
		case c.armed <- delay:
		case <-done:
			return
		}
	}
}

func (c *clock) AfterFunc(delay time.Duration, work func()) func() bool {
	c.mutex.Lock()
	index := len(c.work)
	c.work = append(c.work, work)
	c.stopped = append(c.stopped, false)
	c.fired = append(c.fired, false)
	c.reports = append(c.reports, delay)
	c.mutex.Unlock()
	select {
	case c.queued <- struct{}{}:
	default: // the reporter has a wake-up pending and takes this arm with it
	}
	return func() bool {
		c.mutex.Lock()
		defer c.mutex.Unlock()
		if c.fired[index] {
			return false
		}
		c.stopped[index] = true
		return true
	}
}

// fireAll runs the work of every deadline not stopped before it fired, again for one that fired.
func (c *clock) fireAll() {
	c.mutex.Lock()
	var due []func()
	for index, work := range c.work {
		if !c.stopped[index] {
			c.fired[index] = true
			due = append(due, work)
		}
	}
	c.mutex.Unlock()
	for _, work := range due {
		work()
	}
}

// fireUnfired runs the work of every timer armed and neither fired nor stopped yet.
func (c *clock) fireUnfired() {
	c.mutex.Lock()
	var due []func()
	for index, work := range c.work {
		if !c.fired[index] && !c.stopped[index] {
			c.fired[index] = true
			due = append(due, work)
		}
	}
	c.mutex.Unlock()
	for _, work := range due {
		work()
	}
}

// The clock's arms never wait for a reader: a test that reads none of thousands still fires and
// stops them, and a late reader gets every arm in order.
func TestTheClocksArmsNeverWaitForAReader(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	const arms = 5000
	var ran atomic.Int64
	armedAll := make(chan func() bool)
	go func() {
		var stop func() bool
		for index := range arms {
			stop = timer.AfterFunc(time.Duration(index), func() { ran.Add(1) })
		}
		armedAll <- stop
	}()
	var stop func() bool
	select {
	case stop = <-armedAll:
	case <-time.After(30 * time.Second):
		t.Fatal("an unread arm blocked the next one")
	}
	require.True(t, stop(), "the last timer stops before it fired")
	timer.fireUnfired()
	require.EqualValues(t, arms-1, ran.Load(), "every timer but the stopped one fired")
	drained := time.After(30 * time.Second)
	for index := range arms {
		select {
		case delay := <-timer.armed:
			require.Equal(t, time.Duration(index), delay, "arm %d is reported in order", index)
		case <-drained:
			t.Fatalf("arm %d of %d was never reported", index, arms)
		}
	}
}

func TestAWaitingRunWithoutPushIsCancelledAtItsDeadline(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{WaitingDeadline: 10 * time.Minute, AfterFunc: timer.AfterFunc})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	delay := testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	require.InDelta(t, (10 * time.Minute).Seconds(), delay.Seconds(), 60, "the deadline counts from the request")

	timer.fireAll()
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": model.SummaryNoPush})
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, run.State)
	require.Equal(t, model.SummaryNoPush, run.Summary)
	require.Nil(t, run.CancelledBy, "builder cancelled it, no key")

	timer.fireAll()
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": "its deadline is over or another expiry's"})
}

// silentFeed is a change feed that reports nothing until ctx ends: the reconciliation alone.
type silentFeed struct{}

func (silentFeed) Run(ctx context.Context, _ func(livewire.Change), _ func()) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestTheDispatcherReconcilesWhatAStoppedServerLeft(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	projectID, commit := project(t, application)
	started := make(chan uuid.UUID, 2)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("", started))
	running := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	decided := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	// the verdict of decided was kept beside its log, its write to the record never happened
	encoded, err := json.Marshal(model.TimedOut(5 * time.Second))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(application.Execution.Logs.Directory(decided), "outcome.json"), encoded, 0o600))
	pushed, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("push", "--quiet", application.Execution.Remote.Path(projectID), caller.Snapshot()+":"+pushed.RefName)
	application.Execution.Sandboxes.SetScript(testapplication.Exits("", 0))

	restarted, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers,
		Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{}, Emitter: application.Events,
		Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- restarted.Run(ctx) }()
	application.Events.AwaitFields(t, map[string]string{
		"name": "startup.reconcile", "reconcile.running_finished": "2", "reconcile.running_with_verdict": "1", "reconcile.waiting_queued": "1",
		"reconcile.leftover_sandboxes": "2",
	})
	stop()
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))

	errored, err := application.Runs.ByID(t.Context(), running)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, errored.Verdict)
	require.Equal(t, model.SummaryServerRestarted, errored.Summary)
	require.Contains(t, application.Execution.Sandboxes.Removed(), running, "its container was removed")
	kept, err := application.Runs.ByID(t.Context(), decided)
	require.NoError(t, err)
	require.Equal(t, model.VerdictRed, kept.Verdict, "the verdict kept beside the log is the one recorded")
	require.True(t, kept.TimedOut, "a kept timeout stays one (B132)")
	require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(decided), "outcome.json"))
	green := awaitExecution(t, application, pushed.ID)
	require.Equal(t, model.VerdictGreen, green.Verdict, "the waiting run whose push arrived was queued and ran")
}

func TestAWorkspaceWithReadOnlyFilesIsRemoved(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	application.Execution.Sandboxes.SetScript(func(_ context.Context, job model.Job, _ io.Writer) model.Termination {
		// as Go's module cache leaves its files: read-only files in read-only directories
		module := filepath.Join(job.Workspace, "mod", "example.com", "module@v1.0.0")
		written := errors.Join(
			os.MkdirAll(module, 0o750),
			os.WriteFile(filepath.Join(module, "go.mod"), []byte("module example.com/module\n"), 0o400),
			os.Chmod(module, 0o500),               //nolint:gosec // G302: read-only on purpose, as the module cache leaves it
			os.Chmod(filepath.Dir(module), 0o500), //nolint:gosec // G302: the same
		)
		if written != nil {
			return model.Termination{Kind: model.TerminationExited, ExitCode: 1}
		}
		return model.Termination{Kind: model.TerminationExited}
	})
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.NoDirExists(t, application.Execution.Sandboxes.Jobs()[0].Workspace)
}

// pushDirectly lands a snapshot on the run's ref as a receive-pack cut off before the server
// read it would leave it: the ref is there, the run still waits.
func pushDirectly(t *testing.T, application *testapplication.Application, project uuid.UUID, refName string) string {
	t.Helper()
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(project), commit+":"+refName)
	return commit
}

func TestADeadlineTakesAPushThatLandedButWasNotTaken(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{AfterFunc: timer.AfterFunc})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	commit := pushDirectly(t, application, projectID, requested.RefName)

	timer.fireAll()
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": "its push had arrived; queued"})
	run := awaitExecution(t, application, requested.ID)
	require.Equal(t, model.VerdictGreen, run.Verdict, "the lost push was taken, not cancelled")
	require.Equal(t, commit, run.Commit)
}

// A reconciliation may hold a record read while the run still waited: once the run is past that,
// taking it again keeps the refs of the run and decides nothing anew.
func TestAReconciliationOfAStaleRecordKeepsAnEndedRunsRefs(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	pushDirectly(t, application, projectID, requested.RefName)
	_, err = application.Execution.Intake.Reconcile(t.Context(), *waiting)
	require.NoError(t, err)
	ended := awaitExecution(t, application, requested.ID)

	taken, err := application.Execution.Intake.Reconcile(t.Context(), *waiting)

	require.NoError(t, err)
	require.True(t, taken.Ended())
	require.Equal(t, ended.Tree, taken.Run.Tree)
	_, err = application.Execution.Remote.Snapshot(t.Context(), projectID, requested.ID)
	require.NoError(t, err, "the run's refs are kept")
}

func TestAPushToARunCancelledMeanwhileIsDroppedWithoutABase(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	projectID, _ := project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	pushDirectly(t, application, projectID, requested.RefName)
	cancelled, err := application.Runs.Cancel(asAdmin(t, application), requested.ID)
	require.NoError(t, err)

	taken, err := application.Execution.Intake.Reconcile(t.Context(), *cancelled)
	require.ErrorIs(t, err, model.ErrConflict)
	require.False(t, taken.Decided())
	_, err = application.Execution.Remote.Snapshot(t.Context(), projectID, requested.ID)
	require.ErrorIs(t, err, model.ErrNotFound, "the ref was dropped")
	var advertised strings.Builder
	require.NoError(t, application.Execution.Remote.Advertise(t.Context(), projectID, &advertised))
	require.NotContains(t, advertised.String(), "refs/bases/"+requested.ID.String(), "no base from a run that was not queued")
}

func TestAnExecutionEndsItsLogFollowersWithoutTheChangeFeed(t *testing.T) {
	t.Parallel()
	// Idle: no dispatcher, so no change feed; the execution alone must end the followers.
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer reader.Close()
	// a partial checkout an earlier server left is replaced
	workspace := filepath.Join(application.Execution.Logs.Directory(run), "workspace")
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "partial"), 0o750))

	application.Execution.Sandboxes.SetScript(testapplication.Exits("done\n", 0))
	application.Execution.Executions.Execute(t.Context(), run)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for offset := int64(0); ; {
		size, complete, err := reader.Wait(ctx, offset)
		require.NoError(t, err)
		if complete && size == offset {
			break
		}
		offset = size
	}
	ended, err := reader.Ended(ctx)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, ended.Verdict)
}

// changeThenStop is a change feed that reports one changed run and ends at once, so the
// dispatcher stops while that change may still be handled.
type changeThenStop struct{ run uuid.UUID }

func (f changeThenStop) Run(_ context.Context, onChange func(livewire.Change), onResync func()) error {
	onResync()
	onChange(livewire.Change{Table: "runs", Operation: livewire.ChangeUpdate, ID: f.run.String()})
	return nil
}

// A queued run offered while the dispatcher stops never holds the stop (CON-005).
func TestADispatcherStopsWhileItOffersAQueuedRun(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	for range 20 {
		dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
			RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
			AnswerService: application.Execution.Answers,
			Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: changeThenStop{run: run},
			Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
		})
		require.NoError(t, err)
		stopped := make(chan error, 1)
		go func() { stopped <- dispatcher.Run(t.Context()) }()
		select {
		case err := <-stopped:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal("the dispatcher did not stop")
		}
	}
}

// A reconciliation never waits behind a push of the same run, and a push's wait ends with its
// context.
func TestAPushInFlightIsNotWaitedFor(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	intake := application.Execution.Intake
	release, err := intake.Admit(t.Context(), run.ID)
	require.NoError(t, err)

	_, err = intake.Reconcile(t.Context(), *run)
	require.ErrorIs(t, err, service.ErrPushInFlight)
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = intake.Admit(ended, run.ID)
	require.ErrorIs(t, err, context.Canceled, "a second push stops waiting with its request")
	release()
	taken, err := intake.Reconcile(t.Context(), *run)
	require.NoError(t, err)
	require.False(t, taken.Decided(), "no push landed")
}

// A queued run whose earlier attempt decided a verdict the record never got finishes with that
// verdict, also when the execution meets it before the startup did (B66).
func TestAVerdictAnEarlierAttemptKeptIsTheRunsVerdict(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	directory := application.Execution.Logs.Directory(run)
	require.NoError(t, os.MkdirAll(directory, 0o750))
	kept, err := json.Marshal(model.Errored("the sandbox did not start: an earlier attempt"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(directory, "outcome.json"), kept, 0o600))

	application.Execution.Executions.Execute(t.Context(), run)
	finished, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, finished.Verdict)
	require.Equal(t, "the sandbox did not start: an earlier attempt", finished.Summary)
	require.Empty(t, application.Execution.Sandboxes.Jobs(), "nothing ran again")
	require.NoFileExists(t, filepath.Join(directory, "outcome.json"))
}

// A leftover the runtime does not remove holds a slot, and readiness says so, until a later
// attempt removes it; the queued run then gets the slot (B66, B71).
func TestALeftoverThatCannotBeRemovedHoldsASlot(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	queued := requestRef(t, application, commit)
	leftover := uuid.New()
	application.Execution.Sandboxes.LeaveBehind(leftover, errors.New("the runtime refused"))

	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers,
		Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{},
		Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(), AfterFunc: timer.AfterFunc,
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	application.Events.AwaitFields(t, map[string]string{"name": "startup.reconcile", "reconcile.leftovers_stuck": "1"})
	require.Error(t, dispatcher.Ready(t.Context()), "readiness reports the held slot")
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")

	application.Execution.Sandboxes.LeaveBehind(leftover, nil)
	timer.fireAll()
	application.Events.AwaitFields(t, map[string]string{"name": "startup.leftover", "run.id": leftover.String(), "outcome": "success"})
	require.NoError(t, dispatcher.Ready(t.Context()))
	stop()
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))
	run, err := application.Runs.ByID(t.Context(), queued)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, run.State, "the silent feed offered nothing; the slot is free again for the next offer")
}

// A push that begins after its run's deadline is refused at once; one that began before it may
// complete after it, within its own duration (B66).
func TestAPushIsJudgedByWhenItBegan(t *testing.T) {
	t.Parallel()
	late := func() time.Time { return time.Now().Add(time.Hour) }
	refusing := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, Now: late})
	project(t, refusing)
	requested, err := refusing.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	caller := testapplication.NewCheckout(t)
	caller.Write("a.txt", "a")
	commit := caller.Snapshot()
	output, err := caller.Push(refusing.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.Error(t, err, "a push that begins after the deadline is refused: %s", output)
	refusing.Events.AwaitFields(t, map[string]string{"run.id": requested.ID.String(), "authn.reason": "the run's waiting deadline passed"})

	// The push begins in time (the clock's readings of its discovery and its POST's
	// authentication), completes 20 minutes later, after the 10-minute deadline, within its 30
	// minutes.
	var readings atomic.Int32
	slow := func() time.Time {
		if readings.Add(1) <= 4 {
			return time.Now()
		}
		return time.Now().Add(20 * time.Minute)
	}
	taking := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, Now: slow})
	project(t, taking)
	requested, err = taking.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	output, err = caller.Push(taking.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	run, err := taking.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, run.State, "a push that began in time is taken")
}

// A deadline that meets a push in flight is decided when that push ends, an event, not a timer.
func TestADeadlineThatMeetsAPushIsDecidedWhenThePushEnds(t *testing.T) {
	t.Parallel()
	timer := newClock(t)
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{AfterFunc: timer.AfterFunc})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed")
	release, err := application.Execution.Intake.Admit(t.Context(), requested.ID)
	require.NoError(t, err)
	timer.fireAll()
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": "a push is in flight; decided when it ends"})
	release()
	application.Events.AwaitFields(t, map[string]string{"name": "run.expire", "run.id": requested.ID.String(), "run.expire": model.SummaryNoPush})
}

// A push registers against its run's deadline at its authentication, before its body is read: a
// deadline that meets it then waits for its end (B66).
func TestAPushIsRegisteredAgainstTheDeadlineFromItsAuthentication(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	project(t, application)
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	run, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	intake := application.Execution.Intake
	push, err := intake.Authenticate(t.Context(), "builder", requested.ID.String(), *requested.PushToken, true)
	require.NoError(t, err)
	_, err = intake.Reconcile(t.Context(), *run)
	require.ErrorIs(t, err, service.ErrPushInFlight, "registered before any byte of its body")
	ended := make(chan struct{})
	intake.AfterPush(run.ID, func() { close(ended) })
	intake.Done(push)
	testapplication.Receive(t, ended, testapplication.AwaitDeadline, "ended")

	_, err = intake.Authenticate(t.Context(), "builder", requested.ID.String(), "bldpush_wrong", true)
	require.Error(t, err)
	taken, err := intake.Reconcile(t.Context(), *run)
	require.NoError(t, err, "a refused authentication leaves no registration behind")
	require.False(t, taken.Decided())
}

// A queued run turned away while its leftover was held is not stranded when the leftover's
// removal ended between the turn-away's decision and its freeing of the slot: the removal's
// offer met a taken slot, so the turn-away offers it again (B66, B71).
func TestARunTurnedAwayForItsLeftoverRunsOnceTheLeftoverIsGone(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	application.Execution.Sandboxes.LeaveBehind(run, errors.New("the runtime refused"))
	timer := newClock(t)
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers,
		Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: scriptedFeed{},
		Emitter: application.Events, Slots: 2, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(), AfterFunc: timer.AfterFunc,
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	testapplication.Receive(t, timer.armed, testapplication.AwaitDeadline, "timer.armed") // the leftover holds a slot and waits for its next removal

	dispatcher.TakeSlot(run) // a start came; the loop decided to turn it away
	application.Execution.Sandboxes.LeaveBehind(run, nil)
	timer.fireAll() // the removal succeeds and offers the run, whose slot is still taken
	application.Events.AwaitFields(t, map[string]string{"name": "startup.leftover", "run.id": run.String(), "outcome": "success"})
	dispatcher.TurnAway(ctx, run) // the turn-away frees the slot
	application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String(), "run.verdict": "green"})
	stop()
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))
}

// A reconciliation that fails while a retry of the dispatcher's is pending ends Run with its
// error at once: the retry runs on Run's context, which ends first (LAY-003).
func TestAFailedReconciliationEndsRunWhileARetryIsPending(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	broken, pool := testapplication.NewRepositories(t, postgres)
	pool.Close() // the record is down: every read fails
	runs, err := service.NewRunService(&service.RunServiceOptions{
		RunRepository: broken.Runs, Pins: pinsNothing{}, Trees: application.Execution.Remote, TreeBounds: testBounds,
	})
	require.NoError(t, err)
	leftover := uuid.New()
	application.Execution.Sandboxes.LeaveBehind(leftover, errors.New("the runtime refused"))
	// The leftover's next removal comes at once and succeeds; its read of the run then retries
	// against the record that is down.
	fireAtOnce := func(_ time.Duration, work func()) func() bool {
		application.Execution.Sandboxes.LeaveBehind(leftover, nil)
		go work()
		return func() bool { return false }
	}
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers,
		Sandboxes:     application.Execution.Sandboxes, Logs: application.Execution.Logs, ChangeFeed: silentFeed{},
		Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(), AfterFunc: fireAtOnce,
	})
	require.NoError(t, err)
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(t.Context()) }()
	select {
	case err := <-stopped:
		require.Error(t, err, "the failed reconciliation is Run's error")
	case <-time.After(10 * time.Second):
		t.Fatal("Run waits on a retry instead of returning")
	}
	require.ErrorIs(t, dispatcher.AwaitReconciled(t.Context()), service.ErrNotReconciled, "housekeeping does not wait for a reconciliation that never comes (B75)")
}

// The verdict path of a run waits for no disk flush: the verdict kept beside the log is synced
// only when the record refuses it (B66).
func TestAVerdictTheRecordTakesIsNotSynced(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	var synced atomic.Int32
	application.Execution.Executions.OnSync(func(string) { synced.Add(1) })

	application.Execution.Executions.Execute(t.Context(), run)
	finished, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Zero(t, synced.Load(), "the record took the verdict at once")
	require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(run), "outcome.json"))
}

// A verdict the record refuses is synced before the write is tried again, so it outlasts a
// crash of the machine while the record is down (B66).
func TestAVerdictTheRecordRefusesIsSyncedBeforeTheNextAttempt(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run, err := application.Runs.ByID(t.Context(), requestRef(t, application, commit))
	require.NoError(t, err)
	broken, pool := testapplication.NewRepositories(t, postgres)
	pool.Close() // the record is down: every write fails
	runs, err := service.NewRunService(&service.RunServiceOptions{
		RunRepository: broken.Runs, Pins: pinsNothing{}, Trees: application.Execution.Remote, TreeBounds: testBounds,
	})
	require.NoError(t, err)
	executions, err := service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: runs, Remote: application.Execution.Remote, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		DataDirectory: application.Execution.DataDirectory, ExecutionPolicy: application.Execution.Policy, Emitter: application.Events,
		Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	directory := application.Execution.Logs.Directory(run.ID)
	require.NoError(t, os.MkdirAll(directory, 0o750))
	server, stop := context.WithCancel(t.Context())
	var synced []string
	executions.OnSync(func(directory string) {
		synced = append(synced, directory)
		stop() // the server stops after the first refused write: no second attempt
	})

	executions.Finish(t.Context(), server, run, model.Errored("the sandbox did not start: refused"))
	require.Equal(t, []string{directory}, synced, "synced once, after the first refusal")
	encoded, err := os.ReadFile(filepath.Join(directory, "outcome.json")) //nolint:gosec // G304: the run directory of the test
	require.NoError(t, err)
	var kept model.Outcome
	require.NoError(t, json.Unmarshal(encoded, &kept))
	require.Equal(t, "the sandbox did not start: refused", kept.Summary, "the file still carries the verdict")
}

// A verdict a stopped server left, which the startup cannot write to the record, is synced before
// the write is retried: the file may never have been synced, and the record may stay down past a
// crash of the machine (B66).
func TestARecoveredVerdictTheRecordRefusesIsSynced(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	broken, pool := testapplication.NewRepositories(t, postgres)
	pool.Close() // the record is down: every write fails
	runs, err := service.NewRunService(&service.RunServiceOptions{
		RunRepository: broken.Runs, Pins: pinsNothing{}, Trees: application.Execution.Remote, TreeBounds: testBounds,
	})
	require.NoError(t, err)
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		ChangeFeed: silentFeed{}, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	run := uuid.New()
	directory := application.Execution.Logs.Directory(run)
	require.NoError(t, os.MkdirAll(directory, 0o750))
	kept, err := json.Marshal(model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(directory, "outcome.json"), kept, 0o600)) // saved, never synced
	var synced []string
	application.Execution.Executions.OnSync(func(directory string) { synced = append(synced, directory) })

	ctx, stop := context.WithCancel(t.Context())
	require.Error(t, dispatcher.FinishRecovered(ctx, run, model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"}))
	require.Equal(t, []string{directory}, synced, "synced once its first write failed")
	require.FileExists(t, filepath.Join(directory, "outcome.json"), "the file carries the verdict while the write is retried")
	stop()
	dispatcher.Stop() // the retry ends with the server
}

// An outcome file a crash of the machine left empty or cut off is no verdict: the startup finishes
// its run errored "the server restarted" and removes it, and a staged copy beside it (B66).
func TestAnOutcomeFileACrashLeftEmptyOrCutOffIsNoVerdict(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := project(t, application)
	started := make(chan uuid.UUID, 2)
	application.Execution.Sandboxes.SetScript(testapplication.Blocks("", started))
	empty := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	cutOff := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	require.NoError(t, os.WriteFile(filepath.Join(application.Execution.Logs.Directory(empty), "outcome.json"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(application.Execution.Logs.Directory(empty), "outcome.json.new"), []byte(`{"verdict":"green"}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(application.Execution.Logs.Directory(cutOff), "outcome.json"), []byte(`{"verdict":"gre`), 0o600))

	restarted, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		ChangeFeed: silentFeed{}, Emitter: application.Events, Slots: 1, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- restarted.Run(ctx) }()
	application.Events.AwaitFields(t, map[string]string{
		"name": "startup.reconcile", "outcome": "success", "reconcile.running_finished": "2", "reconcile.running_with_verdict": "0",
	})
	stop()
	require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))

	for _, run := range []uuid.UUID{empty, cutOff} {
		// The first dispatcher sees the run end and stops its execution, which keeps the stages it
		// passed in the outcome file until the record refuses them (B8): it has to be done first.
		application.Events.AwaitFields(t, map[string]string{"name": "run.execute", "run.id": run.String()})
		errored, err := application.Runs.ByID(t.Context(), run)
		require.NoError(t, err)
		require.Equal(t, model.RunStateFinished, errored.State)
		require.Equal(t, model.VerdictErrored, errored.Verdict)
		require.Equal(t, model.SummaryServerRestarted, errored.Summary)
		require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(run), "outcome.json"))
		require.NoFileExists(t, filepath.Join(application.Execution.Logs.Directory(run), "outcome.json.new"))
	}
}

// The outcome of a run whose setup failed while it was queued is synced before the record is
// written: lost in a crash of the machine, the run would execute again and might end green
// (B66). Whatever the spy saw happened before any write of the end.
func TestTheOutcomeOfASetupThatFailedIsSyncedBeforeTheRecordIsWritten(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	application.Execution.Sandboxes.FailCreate(model.ErrImageMissing)
	directory := application.Execution.Logs.Directory(run)
	type sync struct {
		directory string
		kept      model.Outcome
		state     model.RunState
	}
	var synced []sync
	application.Execution.Executions.OnSync(func(directory string) {
		encoded, err := os.ReadFile(filepath.Join(directory, "outcome.json")) //nolint:gosec // G304: the run directory of the test
		require.NoError(t, err)
		var kept model.Outcome
		require.NoError(t, json.Unmarshal(encoded, &kept))
		current, err := application.Runs.ByID(t.Context(), run)
		require.NoError(t, err)
		synced = append(synced, sync{directory: directory, kept: kept, state: current.State})
	})

	application.Execution.Executions.Execute(t.Context(), run)
	require.Len(t, synced, 1, "synced once, when it was written")
	require.Equal(t, directory, synced[0].directory)
	require.Equal(t, model.VerdictErrored, synced[0].kept.Verdict)
	require.Equal(t, model.RunStateQueued, synced[0].state, "synced before the record got the end")
	finished, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.VerdictErrored, finished.Verdict)
	require.NoFileExists(t, filepath.Join(directory, "outcome.json"), "the record holds it, the file goes")
}

// The caches of what the image's tools made are the image's (B70): a run on another image gets a
// fresh go-build and golangci-lint cache, a run on the same image its own again, and the download
// caches are the project's, whatever the image.
func TestAnImageSwitchGivesTheToolsCachesAFreshStart(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	projectID, commit := project(t, application)
	fresh := true
	executed := func() model.Job {
		t.Helper()
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, Fresh: &fresh}, nil)
		require.NoError(t, err)
		require.Equal(t, model.VerdictGreen, awaitExecution(t, application, application.AwaitIntake(t, requested.ID).ID).Verdict)
		jobs := application.Execution.Sandboxes.Jobs()
		return jobs[len(jobs)-1]
	}
	path := func(job model.Job, name string) string {
		for _, cache := range job.Caches {
			if cache.Name == name {
				return cache.Path
			}
		}
		t.Fatalf("no cache %s", name)
		return ""
	}

	first := executed()
	require.Equal(t, testapplication.DigestOf("example.com/sandbox:1"), first.ImageDigest, "the job names the image it was given")
	require.NoError(t, os.WriteFile(filepath.Join(path(first, "go-build"), "testexpire.txt"), []byte("a result of the old tools"), 0o600))
	application.Execution.Sandboxes.SetDigest("example.com/sandbox:1", "sha256:"+strings.Repeat("b", 64)) // the tag moved to a new image
	switched := executed()
	require.NotEqual(t, path(first, "go-build"), path(switched, "go-build"), "another image, a fresh build cache")
	require.NoFileExists(t, filepath.Join(path(switched, "go-build"), "testexpire.txt"))
	require.NotEqual(t, path(first, "golangci-lint"), path(switched, "golangci-lint"))
	require.Equal(t, path(first, "go-mod"), path(switched, "go-mod"), "downloads are the project's")
	require.Equal(t, path(first, "bun"), path(switched, "bun"))
	require.Equal(t, filepath.Join(application.Execution.DataDirectory, "cache", projectID.String(), "go-mod"), path(switched, "go-mod"))

	namespace := filepath.Dir(path(switched, "go-build"))
	old := time.Now().Add(-30 * 24 * time.Hour)
	require.NoError(t, os.Chtimes(namespace, old, old))
	again := executed()
	require.Equal(t, path(switched, "go-build"), path(again, "go-build"), "the same image, its own cache again")
	used, err := os.Stat(namespace)
	require.NoError(t, err)
	require.WithinDuration(t, time.Now(), used.ModTime(), time.Hour, "every use marks it, so housekeeping keeps it")

	// The runs ended and their sandboxes are gone: the first image's caches are in use no more,
	// and go once their time is past.
	firstImage := filepath.Dir(path(first, "go-build"))
	require.NoError(t, os.Chtimes(firstImage, old, old))
	pass(t, application)
	require.NoDirExists(t, firstImage, "released with its run's sandbox")
}

// The executor's image step fails the run before any cache is made: a pull that finds no image is
// errored "the image is missing", its step is stamped, and the run's log says it pulled (B8, B70).
func TestAnImageThatCannotBePulledErrorsTheRunBeforeItsCaches(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	projectID, commit := project(t, application)
	application.Execution.Sandboxes.SetDigest("example.com/sandbox:1", "") // the runtime does not hold it
	application.Execution.Sandboxes.FailImage(fmt.Errorf("pull example.com/sandbox:1: %w: pull access denied", model.ErrImageMissing))
	run := awaitExecution(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.True(t, strings.HasPrefix(run.Summary, "the image is missing"), run.Summary)
	require.NotNil(t, run.Stages.ImageReady, "the image's step counts, though it failed (B8)")
	require.Nil(t, run.Stages.NetworkCreated)
	require.NoDirExists(t, filepath.Join(application.Execution.DataDirectory, "cache", projectID.String(), "images"), "no cache made")
	require.Empty(t, application.Execution.Sandboxes.Jobs(), "no sandbox created")
	log, err := os.ReadFile(application.Execution.Logs.Path(run.ID))
	require.NoError(t, err)
	require.Contains(t, string(log), "pulling the image example.com/sandbox:1", "the run's log says it pulled")
}

// An execution that panics after it took its image's caches releases them all the same: a leaked
// use would keep them from housekeeping for good (B70).
func TestAnExecutionThatPanicsReleasesItsImageCaches(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	took := false
	application.Execution.Sandboxes.OnCreate(func(model.Job) {
		took = application.Execution.Executions.UsesImageCaches(run)
		panic("the runtime client broke")
	})
	func() {
		defer func() { require.NotNil(t, recover()) }()
		application.Execution.Executions.Execute(t.Context(), run)
	}()
	require.True(t, took, "the run used its image's caches when its sandbox was created")
	require.False(t, application.Execution.Executions.UsesImageCaches(run), "released, though the execution panicked")
}
