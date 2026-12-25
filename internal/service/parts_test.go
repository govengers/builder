package service_test

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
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
	return seededProject(t, application, api.Recipe{Name: "check", Parts: parts, TimeoutSeconds: 600, Kind: api.RecipeKindCheck})
}

// seededProject creates the project builder with recipe and seeds its repository with a commit.
func seededProject(t *testing.T, application *testapplication.Application, recipe api.Recipe) (uuid.UUID, string) {
	t.Helper()
	created, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{recipe},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(created.ID), commit+":refs/bases/seed")
	return created.ID, commit
}

// The split recipe docs/cli.md shows is one the server takes as it stands.
func TestTheDocumentedSplitRecipeIsAccepted(t *testing.T) {
	t.Parallel()
	document, err := os.ReadFile("../../docs/cli.md")
	require.NoError(t, err)
	_, section, found := strings.Cut(string(document), "## Splitting a check")
	require.True(t, found)
	_, section, found = strings.Cut(section, "```json\n")
	require.True(t, found)
	block, _, found := strings.Cut(section, "```")
	require.True(t, found)
	var recipe api.Recipe
	decoder := json.NewDecoder(strings.NewReader(block))
	decoder.DisallowUnknownFields()
	require.NoError(t, decoder.Decode(&recipe))
	require.NotEmpty(t, recipe.Parts)

	_, err = testapplication.New(t, postgres).Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "documented", Image: "example.com/sandbox:1", Recipes: []api.Recipe{recipe},
	}, nil)

	require.NoError(t, err)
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
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Shards: new(2)}, api.RecipePart{Name: "e2e", TimeoutSeconds: new(60)})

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
	var intake, queue *int64
	var verdict int64
	require.Eventually(t, func() bool { // the facts follow the changes
		return application.Pool.QueryRow(t.Context(), "SELECT intake_milliseconds, queue_milliseconds, verdict_milliseconds FROM run_facts WHERE run_id = $1", id).Scan(&intake, &queue, &verdict) == nil
	}, testapplication.AwaitDeadline, 20*time.Millisecond)
	require.Nil(t, intake, "a split run's stages are not a run's (B118)")
	require.Nil(t, queue)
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

// queuedByItsPush requests a run of the commit and queues it as its push would.
func queuedByItsPush(t *testing.T, application *testapplication.Application, commit string) uuid.UUID {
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
	return requested.ID
}

// queuedSplit is a split run queued while no dispatcher runs: the record a stopped server left.
func queuedSplit(t *testing.T, application *testapplication.Application, commit string) (uuid.UUID, []model.Run) {
	t.Helper()
	id := queuedByItsPush(t, application, commit)
	parts, err := application.Runs.Parts(t.Context(), id)
	require.NoError(t, err)
	require.Len(t, parts, 2)
	return id, parts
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
	_, err := application.Runs.Start(t.Context(), parts[0].ID, model.Start{
		ImageDigest: testapplication.DigestOf(parts[0].Image), Tree: parts[0].Tree, WorkspaceCommit: parts[0].Commit, ExecutionPolicy: application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	_, err = application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)

	restart(t, application)

	for _, part := range parts {
		ended := awaitEnd(t, application, part.ID)
		require.Equal(t, model.RunStateCancelled, ended.State, "the running one too, not ended as the stopped server's")
		require.Equal(t, "run "+id.String()+" was cancelled", ended.Summary)
	}
}

// A crash between a part's block and its mark writes that block again and counts the part once.
func TestAPartWhoseMarkWasLostIsWrittenAgainAndCountedOnce(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	merger := newMerger(t, application)
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1)})
	require.NoError(t, merger.Settle(t.Context(), id))
	require.NoError(t, merger.Settle(t.Context(), id))
	require.Equal(t, 1, strings.Count(logOf(t, application, id), "[builder] RED lint "), "asked twice, written once")

	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET part_merged_at = NULL WHERE id = $1", parts[0].ID)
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

// A server that took over without the split run's file writes it anew from the record and the
// parts' logs, and goes on behind it.
func TestASplitRunsLostLogIsWrittenAnew(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	merger := newMerger(t, application)
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"})
	require.NoError(t, merger.Settle(t.Context(), id))
	before := logOf(t, application, id)
	require.NoError(t, os.Remove(application.Execution.Logs.Path(id)))

	require.NoError(t, merger.Settle(t.Context(), id))
	require.Equal(t, before, logOf(t, application, id), "byte for byte")
	require.NoError(t, os.Remove(application.Execution.Logs.Path(id)))
	finishPart(t, application, parts[1], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	require.NoError(t, merger.Settle(t.Context(), id))

	log := logOf(t, application, id)
	require.True(t, strings.HasPrefix(log, before), log)
	require.Equal(t, 1, strings.Count(log, "[builder] ok test "), log)
}

// A failed part's log goes into the split run's log whole as long as it fits there, and is cut,
// its beginning and its end, only when it does not (B138).
func TestAFailedPartsLogIsCutOnlyWhenTheSplitRunsLogIsFull(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{LogHead: 64000, LogTail: 2000})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"}, api.RecipePart{Name: "vet", Shards: new(30)})
	long := func(lines int) string {
		return "first line\n" + strings.Repeat("x"+strconv.Itoa(7)+"\n", lines) + "the reason\n"
	}
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"lint": testapplication.Exits(long(6000), 1)}))

	whole := awaitEnd(t, application, requestRef(t, application, commit))
	require.Equal(t, model.VerdictRed, whole.Verdict)
	require.Contains(t, logOf(t, application, whole.ID), long(6000)+"[builder] end of lint\n", "far above an even share of 32 parts, and whole")

	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{
		"lint": testapplication.Exits(long(30000), 1), "test": testapplication.Exits(long(30000), 1),
	}))
	caller := awaitEnd(t, application, requestFresh(t, application, commit))
	log := logOf(t, application, caller.ID)
	for _, label := range []string{"lint", "test"} {
		require.Contains(t, log, "the reason\n[builder] end of "+label+"\n")
		require.Contains(t, log, "bytes left out here; the whole log: builder log "+partsOfRun(t, application, caller.ID)[label].ID.String())
	}
	require.Equal(t, 2, strings.Count(log, "first line\n"))
	require.Less(t, len(log), 64000, "within what the log writes at once")
}

// A log that fits what is written at once together with the lines around it goes in whole.
func TestAFailedPartsLogThatAlmostFillsTheSplitRunsLogIsWhole(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{LogHead: 64000, LogTail: 2000})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"})
	long := strings.Repeat("x", 64000-512) + "\n"
	application.Execution.Sandboxes.SetScript(testapplication.Exits(long, 1))

	run := awaitEnd(t, application, requestRef(t, application, commit))

	require.Equal(t, model.VerdictRed, run.Verdict)
	require.Contains(t, logOf(t, application, run.ID), long+"[builder] end of lint\n")
}

// An ended part whose agent has not ended its log holds nothing else up: the others' lines and
// logs go in, and a cancel of the split run cancels what is open, long before the wait ends.
func TestAPartsUnendedLogHoldsNeitherAnotherPartNorACancel(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(3, 3, 0)
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"}, api.RecipePart{Name: "e2e"})
	id := requestRef(t, application, commit)
	assigned := map[string]protocol.Assign{}
	for range 3 {
		var assign protocol.Assign
		agent.Read(protocol.TypeAssign, &assign)
		assigned[assign.Command[1]] = assign
	}
	parts := partsOfRun(t, application, id)
	client := application.Client(t, testapplication.AdminKey)
	_, err := client.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: parts["lint"].ID}, nil)
	require.NoError(t, err) // its agent never ends its log

	test := assigned["test"]
	agent.SendLog(protocol.LogBytes{Assignment: test.Assignment, Fence: test.Fence, Data: []byte("boom\n")})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: test.Assignment, Fence: test.Fence, Bytes: 5})
	exit := 1
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: test.Assignment, Fence: test.Fence, LogBytes: 5,
		Outcome: protocol.Outcome{Verdict: "red", ExitCode: &exit}, Digest: "sha256:" + strings.Repeat("0", 64),
	})
	require.Eventually(t, func() bool {
		return strings.Contains(logOf(t, application, id), "boom\n[builder] end of test\n")
	}, testapplication.AwaitDeadline, 20*time.Millisecond)

	_, err = client.CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, awaitEnd(t, application, parts["e2e"].ID).State)
}

// A log its agent still owes is not complete, though nothing has written it yet: the merge waits
// for the dispatcher's end of it and for its bytes, and takes them when the writer closes.
func TestAnOwedLogIsWaitedForBeforeItsPartIsMarked(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	finishPart(t, application, parts[1], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	_, err := application.Runs.Abort(t.Context(), parts[0].ID, "cancelled")
	require.NoError(t, err)
	var owed atomic.Bool
	owed.Store(true)
	asked := make(chan struct{}, 8)
	merger, err := service.NewPartsService(&service.PartsServiceOptions{
		RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events,
		LogOwed: func(uuid.UUID) bool {
			defer func() { asked <- struct{}{} }()
			return owed.Load()
		},
	})
	require.NoError(t, err)
	settled := make(chan error, 1)
	go func() { settled <- merger.Settle(context.WithoutCancel(t.Context()), id) }()
	testapplication.Receive(t, asked, testapplication.AwaitDeadline, "asked whether the log is owed")

	// the agent's first frame comes now
	log, err := application.Execution.Logs.Create(parts[0].ID)
	require.NoError(t, err)
	_, err = log.Write([]byte("late frame\n"))
	require.NoError(t, err)
	owed.Store(false)
	application.Execution.Logs.End(parts[0].ID)
	require.NoError(t, log.CloseDurably())

	require.NoError(t, testapplication.Receive(t, settled, testapplication.AwaitDeadline, "settled"))
	require.Contains(t, logOf(t, application, id), "late frame\n[builder] end of lint\n")
}

// A log that fits to the last byte goes in whole.
func TestAFailedPartsLogThatFitsExactlyIsWhole(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{LogHead: 64000, LogTail: 2000})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"})
	run := func(content string) string {
		application.Execution.Sandboxes.SetScript(testapplication.Exits(content, 1))
		return logOf(t, application, awaitEnd(t, application, requestFresh(t, application, commit)).ID)
	}
	around := len(run("short\n")) - len("short\n")
	content := strings.Repeat("x", 64000-around-1) + "\n"

	log := run(content)

	require.Len(t, log, 64000)
	require.Contains(t, log, content+"[builder] end of lint\n")
}

// A paused server writes nothing (B81): a resynchronisation leaves the parts of an ended split
// run to the resume.
func TestAResynchronisationOfAPausedServerWritesNothing(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	application.Execution.Dispatcher.Pause()

	require.NoError(t, application.Execution.Dispatcher.ResumeSplits(t.Context()))

	for _, part := range parts {
		current, err := application.Runs.ByID(t.Context(), part.ID)
		require.NoError(t, err)
		require.Equal(t, model.RunStateQueued, current.State)
	}
}

// Recovery reads the split runs due in batches and reaches those past the first.
func TestRecoveryReachesEverySplitRunPastOneBatch(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	queuedSplit(t, application, commit)
	// split runs that run without parts: none holds what it declares
	_, err := application.Pool.Exec(t.Context(), `INSERT INTO runs (id, project_id, recipe, parts, timeout_seconds, kind, image, state, commit_hash, tree_hash, requested_by, fresh, queued_at, started_at)
		SELECT gen_random_uuid(), project_id, recipe, parts, timeout_seconds, kind, image, state, commit_hash, tree_hash, requested_by, fresh, queued_at, started_at
		FROM runs, generate_series(1, 150) WHERE parts IS NOT NULL`)
	require.NoError(t, err)

	due, err := newMerger(t, application).Recover(t.Context())

	require.NoError(t, err)
	require.Len(t, due, 151)
	var running int
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM runs WHERE parts IS NOT NULL AND state = 'running'").Scan(&running))
	require.Equal(t, 1, running)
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
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Shards: new(2)})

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

// A declaration this server cannot read, a later server's with a field it does not know, runs
// nothing and is never green (B135, B136).
func TestPartsTheServerCannotReadNeverRunAndNeverPass(t *testing.T) {
	t.Parallel()
	const unknown = `[{"name":"lint","command":["just","lint"],"shards":1,"timeoutSeconds":60,"after":[]}]`
	t.Run("at a request", func(t *testing.T) {
		t.Parallel()
		application := testapplication.New(t, postgres)
		_, commit := splitProject(t, application, api.RecipePart{Name: "lint"})
		_, err := application.Pool.Exec(t.Context(), "UPDATE recipes SET parts = $1", unknown)
		require.NoError(t, err)
		_, err = application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
		require.ErrorContains(t, err, "400 invalid_request")
		var runs int
		require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM runs").Scan(&runs))
		require.Zero(t, runs)
	})
	// the second part is broken: the first must not run and pass alone
	const half = `[{"name":"lint","command":["just","lint"],"shards":1,"timeoutSeconds":60},{"name":"test","command":["x"],"timeoutSeconds":60}]`
	for name, stored := range map[string]string{"an unknown field": unknown, "no part": `[]`, "a part without shards": half} {
		t.Run("at the queue, "+name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			_, commit := splitProject(t, application, api.RecipePart{Name: "lint"})
			requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
			require.NoError(t, err)
			_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET parts = $1", stored)
			require.NoError(t, err)
			queued, err := application.Runs.Queue(t.Context(), requested.ID, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1, Bytes: 1}, model.Stages{})
			require.NoError(t, err)
			require.Equal(t, model.VerdictErrored, queued.Verdict)
			require.Equal(t, model.SummaryUnreadableParts, queued.Summary)
			parts, err := application.Runs.Parts(t.Context(), requested.ID)
			require.NoError(t, err)
			require.Empty(t, parts)
		})
	}
	// a split run that runs already, under a server that reads its declaration as another
	for name, stored := range map[string]string{
		"unreadable": unknown, "other parts": `[{"name":"vet","command":["just","vet"],"shards":1,"timeoutSeconds":60}]`,
		"another command":      `[{"name":"lint","command":["just","lint"],"shards":1,"timeoutSeconds":600},{"name":"test","command":["just","integration"],"shards":1,"timeoutSeconds":600}]`,
		"a part with no shard": `[{"name":"lint","command":["just","lint"],"shards":1,"timeoutSeconds":60},{"name":"test","command":["just","test"],"shards":0,"timeoutSeconds":60}]`,
	} {
		t.Run("while it runs, "+name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
			_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
			id, parts := queuedSplit(t, application, commit)
			finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
			_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET parts = $1 WHERE id = $2", stored, id)
			require.NoError(t, err)

			restart(t, application)

			run := awaitEnd(t, application, id)
			require.Equal(t, model.VerdictErrored, run.Verdict)
			require.Equal(t, model.SummaryUnreadableParts, run.Summary)
			part := awaitEnd(t, application, parts[1].ID)
			require.Equal(t, model.RunStateCancelled, part.State)
			require.Equal(t, "run "+id.String()+" ended without its parts", part.Summary)
		})
	}
}

// A second queue of the same snapshot that loses to the first answers the run (B66), and the
// parts are inserted once.
func TestQueueingASplitRunTwiceAtOnceQueuesItOnce(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	for range 10 {
		requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
		require.NoError(t, err)
		answers := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := application.Runs.Queue(context.WithoutCancel(t.Context()), requested.ID, model.Snapshot{Commit: commit, Tree: commit}, model.TreeTotals{Files: 1, Bytes: 1}, model.Stages{})
				answers <- err
			}()
		}
		require.NoError(t, <-answers)
		require.NoError(t, <-answers)
		parts, err := application.Runs.Parts(t.Context(), requested.ID)
		require.NoError(t, err)
		require.Len(t, parts, 2)
	}
}

// A part that moves between the cancel's read and its write is read again and cancelled.
func TestAPartThatMovedUnderItsCancelIsCancelledAllTheSame(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)
	// the first write of a part's cancel changes no row, as one that lost to another move
	_, err = application.Pool.Exec(t.Context(), `CREATE SEQUENCE lost_writes;
		CREATE FUNCTION lose_one_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN IF nextval('lost_writes') = 1 THEN RETURN NULL; END IF; RETURN NEW; END $$;
		CREATE TRIGGER lose_one_write BEFORE UPDATE ON runs FOR EACH ROW WHEN (NEW.parent_run IS NOT NULL AND NEW.state = 'cancelled')
		EXECUTE FUNCTION lose_one_write()`)
	require.NoError(t, err)

	require.NoError(t, newMerger(t, application).Settle(t.Context(), id))

	for _, part := range parts {
		require.Equal(t, model.RunStateCancelled, awaitEnd(t, application, part.ID).State)
	}
}

// Every split run due is found, past a page of the read.
func TestEverySplitRunDueIsFoundPastOnePage(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	queuedSplit(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), `INSERT INTO runs (id, project_id, recipe, parts, timeout_seconds, kind, image, state, commit_hash, tree_hash, requested_by, fresh, queued_at, started_at)
		SELECT gen_random_uuid(), project_id, recipe, parts, timeout_seconds, kind, image, state, commit_hash, tree_hash, requested_by, fresh, queued_at, started_at
		FROM runs, generate_series(1, 2000) WHERE parts IS NOT NULL`)
	require.NoError(t, err)

	due, err := application.Runs.SplitRunsDue(t.Context())

	require.NoError(t, err)
	require.Len(t, due, 2001)
}

func newMerger(t *testing.T, application *testapplication.Application) *service.PartsService {
	t.Helper()
	merger, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events})
	require.NoError(t, err)
	return merger
}

// requestFresh requests a run of the commit that the record may not answer.
func requestFresh(t *testing.T, application *testapplication.Application, commit string) uuid.UUID {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit, Fresh: new(true)}, nil)
	require.NoError(t, err)
	return application.AwaitIntake(t, requested.ID).ID
}

// An explicit 0 is no default: a part's shards and timeout are at least 1 when given (B135).
func TestAPartsGivenShardsAndTimeoutAreAtLeastOne(t *testing.T) {
	t.Parallel()
	client := testapplication.New(t, postgres).Client(t, testapplication.AdminKey)
	for name, declared := range map[string]api.RecipePart{
		"shards":  {Name: "lint", Command: []string{"just"}, Shards: new(0)},
		"timeout": {Name: "lint", Command: []string{"just"}, TimeoutSeconds: new(0)},
	} {
		_, err := client.CreateProject(t.Context(), api.CreateProjectRequest{
			Name: "builder", Image: "example.com/sandbox:1",
			Recipes: []api.Recipe{{Name: "check", Parts: []api.RecipePart{declared}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
		}, nil)
		require.ErrorContains(t, err, "400 invalid_request", name)
	}
}

// A split run that still waits keeps the images its copied recipe names for its parts targets: its
// part runs get their rows only when it is queued. The project drops a part's image between the
// request and the push, and the part still finds the agent that holds it (B91, B135, B143).
func TestAWaitingSplitRunKeepsItsPartsImagesTargets(t *testing.T) {
	t.Parallel()
	const browser = "example.com/browser:1"
	application := routed(t, time.Hour)
	projectID, _ := splitProject(t, application, api.RecipePart{Name: "journeys", Image: browser})
	awaitTargets(t, application, 2) // the pool's first read of the project comes after its creation answered
	client := application.Client(t, testapplication.AdminKey)
	requested, err := client.RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)

	recipes := []api.Recipe{{Name: "check", Parts: []api.RecipePart{{Name: "journeys", Command: []string{"just", "journeys"}}}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}}
	_, err = client.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Recipes: recipes}, nil)
	require.NoError(t, err)
	// A project made behind that change: the pool's read that shows its image read the change too,
	// and the dropped image stays with its waiting run.
	_, err = client.CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "later", Image: "example.com/later:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"true"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	awaitTargets(t, application, 3)

	holder := connectAnswerAgent(t, application, "agent-1")
	holder.holds(t, application, projectID, firstImage, browser)
	holder.Capacity(1, 0, 0)
	other := connectAnswerAgent(t, application, "agent-2")
	other.holds(t, application, projectID, firstImage)
	other.Capacity(1, 1, 0)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n\nfunc main() {}\n")
	commit := caller.Snapshot()
	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)
	require.NoError(t, err, output)
	require.Eventually(t, func() bool {
		var queued int
		err := application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM runs WHERE parent_run = $1 AND state = 'queued'", requested.ID).Scan(&queued)
		return err == nil && queued == 1
	}, 20*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		_, waiting := application.Execution.Dispatcher.Counts()
		return waiting == 1
	}, testapplication.AwaitDeadline, 5*time.Millisecond)
	other.Capacity(1, 1, 0) // it has the free slot and not the part's image
	other.AwaitTaken()
	_, waiting := application.Execution.Dispatcher.Counts()
	require.Equal(t, 1, waiting, "it does not hold the part's image")

	holder.Capacity(1, 1, 0)
	var assign protocol.Assign
	holder.Read(protocol.TypeAssign, &assign)
	require.Equal(t, browser, assign.Image)
}
