package service_test

import (
	"context"
	"io"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// splitProject creates the project builder whose recipe check is split into parts, each running
// "just <name>", and seeds its repository with a commit.
func splitProject(t *testing.T, application *testapplication.Application, parts ...api.RecipePart) (uuid.UUID, string) {
	t.Helper()
	for index := range parts {
		parts[index].Command = []string{"just", parts[index].Name}
	}
	created, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "builder", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Parts: parts, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(created.ID), commit+":refs/bases/seed")
	return created.ID, commit
}

// byPart is a fake sandbox that runs each part as scripts says, green when it says nothing.
func byPart(scripts map[string]testapplication.Script) testapplication.Script {
	return func(ctx context.Context, job model.Job, log io.Writer) model.Termination {
		script, found := scripts[job.Command[1]]
		if !found {
			script = testapplication.Exits(job.Command[1]+" passed\n", 0)
		}
		return script(ctx, job, log)
	}
}

// held is a part that runs until release closes, then exits 0.
func held(started chan<- uuid.UUID, release <-chan struct{}) testapplication.Script {
	return func(ctx context.Context, job model.Job, _ io.Writer) model.Termination {
		started <- job.Run
		select {
		case <-release:
			return model.Termination{Kind: model.TerminationExited}
		case <-ctx.Done():
			return model.Termination{Kind: model.TerminationCancelled}
		}
	}
}

// awaitEnd waits until the run ended and answers it.
func awaitEnd(t *testing.T, application *testapplication.Application, id uuid.UUID) model.Run {
	t.Helper()
	var ended model.Run
	require.Eventually(t, func() bool {
		run, err := application.Runs.ByID(context.WithoutCancel(t.Context()), id)
		if err != nil || !run.State.Ended() {
			return false
		}
		ended = *run
		return true
	}, testapplication.AwaitDeadline, 20*time.Millisecond, "run %s never ended", id)
	return ended
}

func partsOfRun(t *testing.T, application *testapplication.Application, id uuid.UUID) map[string]model.Run {
	t.Helper()
	parts, err := application.Runs.Parts(t.Context(), id)
	require.NoError(t, err)
	byLabel := map[string]model.Run{}
	for _, part := range parts {
		byLabel[part.PartLabel()] = part
	}
	return byLabel
}

func logOf(t *testing.T, application *testapplication.Application, id uuid.UUID) string {
	t.Helper()
	content, err := os.ReadFile(application.Execution.Logs.Path(id))
	if err != nil {
		return ""
	}
	return string(content)
}

func TestASplitRunIsItsPartsMerged(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Shards: 2}, api.RecipePart{Name: "e2e", TimeoutSeconds: 60})

	id := requestRef(t, application, commit)
	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictGreen, run.Verdict)
	require.Equal(t, "4 parts green", run.Summary)
	require.Equal(t, new(0), run.ExitCode)
	require.Nil(t, run.Stages.SlotGranted, "a split run takes no slot")
	parts, err := application.Runs.Parts(t.Context(), id)
	require.NoError(t, err)
	labels := make([]string, 0, len(parts))
	for _, part := range parts {
		labels = append(labels, part.PartLabel())
		require.Equal(t, model.VerdictGreen, part.Verdict)
		require.Equal(t, commit, part.Commit)
		require.NotNil(t, part.PartMergedAt)
	}
	require.Equal(t, []string{"lint", "unit 1/2", "unit 2/2", "e2e"}, labels, "in declared order")
	require.Equal(t, time.Minute, parts[3].Recipe.Timeout)
	shards := []string{}
	for _, job := range application.Execution.Sandboxes.Jobs() {
		shards = append(shards, strings.Join(job.Shard.Variables(), " "))
	}
	require.ElementsMatch(t, []string{"", "BUILDER_SHARD_INDEX=1 BUILDER_SHARD_TOTAL=2", "BUILDER_SHARD_INDEX=2 BUILDER_SHARD_TOTAL=2", ""}, shards)
	log := logOf(t, application, id)
	require.True(t, strings.HasPrefix(log, "[builder] 4 parts: lint, unit 1/2, unit 2/2, e2e\n"), log)
	require.Equal(t, 4, strings.Count(log, "[builder] ok "), log)
	require.NotContains(t, log, "passed", "a green part's log stays its own")

	client := application.Client(t, testapplication.AdminKey)
	listed, err := client.GetRuns(t.Context(), apiclient.RunsListQuery{})
	require.NoError(t, err)
	require.Len(t, listed.Items, 1, "the list holds the split run, not its parts")
	answered, err := client.GetRunParts(t.Context(), apiclient.RunPartsParameters{ID: id})
	require.NoError(t, err)
	require.Len(t, answered.Items, 4)
	require.Equal(t, &id, answered.Items[1].ParentRun)
	require.Equal(t, new(2), answered.Items[1].ShardTotal)
	require.Nil(t, answered.Items[0].ShardTotal)

	// the same tree again: every part from the record, the shards each from their own run
	again := awaitEnd(t, application, requestRef(t, application, commit))
	require.Equal(t, "4 parts green, 4 from the record", again.Summary)
	require.Len(t, application.Execution.Sandboxes.Jobs(), 4, "nothing executed")
	for label, part := range partsOfRun(t, application, again.ID) {
		require.Equal(t, new(partsOfRun(t, application, id)[label].ID), part.AnsweredFrom, label)
	}
}

func TestARedPartIsInTheLogBeforeTheOthersEndAndAloneRunsAgain(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{
		"lint": testapplication.Exits("lint: unused variable", 3), "test": held(started, release),
	}))

	id := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	require.Eventually(t, func() bool {
		return strings.Contains(logOf(t, application, id), "lint: unused variable\n[builder] end of lint\n")
	}, testapplication.AwaitDeadline, 20*time.Millisecond)
	open, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, open.State, "no fail-fast")
	close(release)

	run := awaitEnd(t, application, id)
	require.Equal(t, model.VerdictRed, run.Verdict)
	require.Equal(t, new(3), run.ExitCode)
	require.Equal(t, "1 of 2 parts red: lint", run.Summary)
	require.Contains(t, logOf(t, application, id), "[builder] RED lint ")

	application.Execution.Sandboxes.SetScript(byPart(nil))
	again := awaitEnd(t, application, requestRef(t, application, commit))
	require.Equal(t, "2 parts green, 1 from the record", again.Summary)
	require.Len(t, application.Execution.Sandboxes.Jobs(), 3, "only the red part executed again")
}

func TestAnErroredAndACancelledPartMakeTheRunErrored(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"}, api.RecipePart{Name: "e2e"})
	started := make(chan uuid.UUID, 1)
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{
		"lint": testapplication.Ends(model.Termination{Kind: model.TerminationLost, Detail: "gone"}),
		"test": held(started, nil),
	}))

	id := requestRef(t, application, commit)
	part := testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: part}, nil)
	require.NoError(t, err)

	run := awaitEnd(t, application, id)
	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Equal(t, "2 of 3 parts errored: lint, test", run.Summary)
	log := logOf(t, application, id)
	require.Contains(t, log, "[builder] ERRORED lint ")
	require.Contains(t, log, "the sandbox was lost: gone")
	require.Contains(t, log, "[builder] ERRORED test ")
}

func TestCancellingASplitRunCancelsItsOpenParts(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Slots: 1})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	started := make(chan uuid.UUID, 2)
	application.Execution.Sandboxes.SetScript(held(started, nil))

	id := requestRef(t, application, commit)
	testapplication.Receive(t, started, testapplication.AwaitDeadline, "started")
	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)

	for label, part := range partsOfRun(t, application, id) {
		ended := awaitEnd(t, application, part.ID)
		require.Equal(t, model.RunStateCancelled, ended.State, label)
		require.Equal(t, "run "+id.String()+" was cancelled", ended.Summary, label)
	}
	run, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, run.State)
}

// queuedSplit is a split run queued while no dispatcher runs: the record a stopped server left.
func queuedSplit(t *testing.T, application *testapplication.Application, commit string) (uuid.UUID, []model.Run) {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	waiting, err := application.Runs.ByID(t.Context(), requested.ID)
	require.NoError(t, err)
	tree, err := application.Execution.Remote.TreeOf(t.Context(), waiting.ProjectID, commit)
	require.NoError(t, err)
	queued, err := application.Runs.Queue(t.Context(), requested.ID, model.Snapshot{Commit: commit, Tree: tree}, model.TreeTotals{Files: 1, Bytes: 1}, model.Stages{})
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, queued.State)
	// a repeated queue of the same snapshot changes nothing (B66)
	_, err = application.Runs.Queue(t.Context(), requested.ID, model.Snapshot{Commit: commit, Tree: tree}, model.TreeTotals{Files: 1, Bytes: 1}, model.Stages{})
	require.NoError(t, err)
	parts, err := application.Runs.Parts(t.Context(), requested.ID)
	require.NoError(t, err)
	require.Len(t, parts, 2)
	return requested.ID, parts
}

// finishPart runs a part of an idle application to its end.
func finishPart(t *testing.T, application *testapplication.Application, part model.Run, outcome model.Outcome) {
	t.Helper()
	_, err := application.Runs.Start(t.Context(), part.ID, model.Start{
		ImageDigest: testapplication.DigestOf(part.Image), Tree: part.Tree, WorkspaceCommit: part.Commit, ExecutionPolicy: application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	_, err = application.Runs.Finish(t.Context(), part.ID, outcome, model.Stages{})
	require.NoError(t, err)
}

// restart runs a dispatcher over the idle application's record until the test ends.
func restart(t *testing.T, application *testapplication.Application) {
	t.Helper()
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{Connect: connectTo(application.Pool)})
	require.NoError(t, err)
	dispatcher, err := service.NewDispatcher(&service.DispatcherOptions{
		RunService: application.Runs, IntakeService: application.Execution.Intake, ExecutionService: application.Execution.Executions,
		AnswerService: application.Execution.Answers, Sandboxes: application.Execution.Sandboxes, Logs: application.Execution.Logs,
		ChangeFeed: feed, Emitter: application.Events, Slots: 2, WaitingDeadline: time.Hour, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	stopped := make(chan error, 1)
	go func() { stopped <- dispatcher.Run(ctx) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-stopped)
	})
}

func connectTo(pool *pgxpool.Pool) func(context.Context) (*pgx.Conn, error) {
	return func(ctx context.Context) (*pgx.Conn, error) {
		return pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
	}
}

func TestARestartMergesWhatAStoppedServerLeftAndNoPartTwice(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"})

	restart(t, application)

	run := awaitEnd(t, application, id)
	require.Equal(t, model.VerdictRed, run.Verdict, "the running split run was not ended as a run of the stopped server")
	require.Equal(t, "1 of 2 parts red: lint", run.Summary)
	log := logOf(t, application, id)
	require.Equal(t, 1, strings.Count(log, "[builder] RED lint "), log)
	require.Equal(t, 1, strings.Count(log, "[builder] ok test "), log)
	require.Equal(t, new(int64(len(log))), run.Stages.LogBytes)
}

func TestARestartCancelsThePartsOfARunCancelledMeanwhile(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)

	restart(t, application)

	for _, part := range parts {
		require.Equal(t, model.RunStateCancelled, awaitEnd(t, application, part.ID).State)
	}
}

// A crash between a part's block and its mark writes that block again and counts the part once.
func TestAPartWhoseMarkWasLostIsWrittenAgainAndCountedOnce(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	merger, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Logs: application.Execution.Logs, Emitter: application.Events})
	require.NoError(t, err)
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1)})
	require.NoError(t, merger.Settle(t.Context(), id))
	require.NoError(t, merger.Settle(t.Context(), id))
	require.Equal(t, 1, strings.Count(logOf(t, application, id), "[builder] RED lint "), "asked twice, written once")

	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET part_merged_at = NULL WHERE id = $1", parts[0].ID)
	require.NoError(t, err)
	require.NoError(t, merger.Settle(t.Context(), id))
	finishPart(t, application, parts[1], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	require.NoError(t, merger.Settle(t.Context(), id))

	run, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, "1 of 2 parts red: lint", run.Summary)
	log := logOf(t, application, id)
	require.Equal(t, 2, strings.Count(log, "[builder] RED lint "), log)
	require.Equal(t, 1, strings.Count(log, "[builder] 2 parts: "), log)
}

// A failed part's long log keeps its beginning and its end within the split run's log.
func TestALongLogOfAFailedPartIsCutInTheSplitRunsLog(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{LogHead: 6000, LogTail: 2000})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	long := "first line\n" + strings.Repeat("x"+strconv.Itoa(7)+"\n", 2000) + "the reason\n"
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"lint": testapplication.Exits(long, 1)}))

	id := requestRef(t, application, commit)
	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictRed, run.Verdict)
	log := logOf(t, application, id)
	require.Contains(t, log, "first line\n")
	require.Contains(t, log, "the reason\n[builder] end of lint\n")
	require.Contains(t, log, "bytes left out here; the whole log: builder log --source "+partsOfRun(t, application, id)["lint"].ID.String())
	require.Less(t, len(log), 8000)
}

// A pushed snapshot's parts execute at P(T), the commit a run of it executes at (B67), and are
// answered by a later run of the same tree, pushed or not.
func TestAPushedSplitRunsPartsExecuteAtTheSnapshotCommit(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, _ = splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	client := application.Client(t, testapplication.AdminKey)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main // pushed\n")
	push := func() model.Run {
		requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
		require.NoError(t, err)
		output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, caller.Snapshot()+":"+requested.RefName)
		require.NoError(t, err, output)
		return awaitEnd(t, application, requested.ID)
	}

	first := push()
	require.Equal(t, model.VerdictGreen, first.Verdict, logOf(t, application, first.ID))
	workspace, err := application.Execution.Remote.SnapshotCommitID(first.Tree)
	require.NoError(t, err)
	for label, part := range partsOfRun(t, application, first.ID) {
		require.Equal(t, workspace, part.Commit, label)
		require.Equal(t, first.Tree, part.Tree, label)
		require.False(t, part.Pushed, label)
	}

	require.Equal(t, "2 parts green, 2 from the record", push().Summary)
}

// Under agents every part is assigned like any run, a shard with its variables, and the split
// run's log takes a failed part's log as the leader copied it (B89).
func TestASplitRunsPartsAreAssignedToAnAgent(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(3, 3, 0)
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Shards: 2})

	id := requestRef(t, application, commit)
	shards := []model.Shard{}
	for range 3 {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		require.Equal(t, commit, assign.Commit)
		exit, verdict, output := 0, "green", ""
		if assign.Command[1] == "lint" {
			exit, verdict, output = 1, "red", "lint: unused\n"
		}
		if assign.Shard != nil {
			shards = append(shards, *assign.Shard)
		}
		if output != "" {
			agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte(output)})
		}
		agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: int64(len(output))})
		agent.Send(protocol.Finished{
			Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: int64(len(output)),
			Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit}, Digest: "sha256:" + strings.Repeat("0", 64),
		})
	}

	run := awaitEnd(t, application, id)
	require.Equal(t, "1 of 3 parts red: lint", run.Summary)
	require.ElementsMatch(t, []model.Shard{{Index: 1, Total: 2}, {Index: 2, Total: 2}}, shards)
	require.Contains(t, logOf(t, application, id), "lint: unused\n[builder] end of lint\n")
}
