package service_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// buildsAndTests are a part that leaves a test binary and two shards that need it.
func buildsAndTests() []api.RecipePart {
	return []api.RecipePart{
		{Name: "build", Outputs: []string{"sandbox/test"}},
		{Name: "service", Shards: new(2), Needs: []string{"build"}},
	}
}

// followed is a split run of parts on an application whose dispatcher runs, its part build held
// until it has kept its file.
type followed struct {
	application *testapplication.Application
	id          uuid.UUID
	release     func()
	hash        string
}

func startFollowed(t *testing.T, scripts map[string]testapplication.Script, parts ...api.RecipePart) followed {
	t.Helper()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	if scripts == nil {
		scripts = map[string]testapplication.Script{}
	}
	if _, scripted := scripts["build"]; !scripted {
		scripts["build"] = held(started, release)
	}
	application.Execution.Sandboxes.SetScript(byPart(scripts))
	_, commit := splitProject(t, application, parts...)
	id := requestRef(t, application, commit)
	build := testapplication.Receive(t, started, testapplication.AwaitDeadline, "the build's start")
	return followed{application: application, id: id, release: func() { close(release) }, hash: keepFile(t, application, build, "sandbox/test")}
}

// The followers are queued once their part is green and in the log, whatever else still runs, and
// are given its files (B168).
func TestFollowersAreQueuedBehindTheirGreenPartNotBehindTheOthers(t *testing.T) {
	t.Parallel()
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	split := startFollowed(t, map[string]testapplication.Script{"slow": held(started, release)}, append(buildsAndTests(), api.RecipePart{Name: "slow"})...)
	<-started
	split.release()

	require.Eventually(t, func() bool {
		parts := partsOfRun(t, split.application, split.id)
		return parts["service 1/2"].State.Ended() && parts["service 2/2"].State.Ended()
	}, testapplication.AwaitDeadline, 20*time.Millisecond)
	close(release)
	run := awaitEnd(t, split.application, split.id)

	require.Equal(t, "4 parts green", run.Summary)
	parts := partsOfRun(t, split.application, split.id)
	require.True(t, parts["build"].Files.Prepares)
	require.Equal(t, []model.PartInput{{Name: "build/sandbox/test", SHA256: split.hash}}, parts["service 2/2"].Files.Inputs)
	require.NotEqual(t, parts["build"].ExecutionPolicy, parts["service 2/2"].ExecutionPolicy)
	require.Contains(t, logOf(t, split.application, split.id), "[builder] then service 1/2, service 2/2\n")
}

// A red preparing part has no followers, the others run to their end, and the log says why (B168).
func TestARedPreparingPartQueuesNoFollower(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"build": testapplication.Exits("no\n", 1)}))
	_, commit := splitProject(t, application, append(buildsAndTests(), api.RecipePart{Name: "lint"})...)

	id := requestRef(t, application, commit)
	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictRed, run.Verdict)
	require.Equal(t, "1 of 2 parts red: build", run.Summary)
	require.Len(t, partsOfRun(t, application, id), 2)
	require.Contains(t, logOf(t, application, id), "[builder] service not run: build is red\n")
}

// The closing part runs behind the followers and is given their files, not the preparing part's.
func TestTheClosingPartRunsBehindTheFollowers(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	lintStarted, lintRelease := make(chan uuid.UUID, 1), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"build": held(started, release), "lint": held(lintStarted, lintRelease)}))
	commit := closingProject(t, application, append(buildsAndTests(), api.RecipePart{Name: "lint", Outputs: []string{"lint.txt"}})...)
	id := requestRef(t, application, commit)
	keepFile(t, application, <-started, "sandbox/test")
	hash := keepFile(t, application, <-lintStarted, "lint.txt")
	close(release)
	close(lintRelease)

	run := awaitEnd(t, application, id)

	require.Equal(t, "5 parts green", run.Summary)
	require.Equal(t, []model.PartInput{{Name: "lint/lint.txt", SHA256: hash}}, partsOfRun(t, application, id)["closing"].Files.Inputs)
}

// A follower with inputs runs on the tree they name, cut at its insertion (B141, B168).
func TestAFollowerWithInputsRunsOnItsOwnTree(t *testing.T) {
	t.Parallel()
	parts := buildsAndTests()
	parts[1].Inputs = []string{"main.go"}
	split := startFollowed(t, nil, parts...)
	split.release()

	run := awaitEnd(t, split.application, split.id)

	require.Equal(t, "3 parts green", run.Summary)
	held := partsOfRun(t, split.application, split.id)
	require.NotEqual(t, held["build"].Commit, held["service 1/2"].Commit)
}

// A preparing part whose files the record does not hold ends the split run errored (B168).
func TestAPreparingPartWithoutItsFilesEndsTheSplitRunErrored(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	_, commit := splitProject(t, application, buildsAndTests()...)

	id := requestRef(t, application, commit)
	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Equal(t, "service not run: the record holds no file of the output sandbox/test of build", run.Summary)
	require.Len(t, partsOfRun(t, application, id), 1)
}

// prepared is the record a stopped server left: the preparing part ended green with its file, the
// followers not queued.
func prepared(t *testing.T) (*testapplication.Application, uuid.UUID) {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, append(buildsAndTests(), api.RecipePart{Name: "lint"})...)
	id, parts := queuedSplit(t, application, commit)
	keepFile(t, application, parts[0].ID, "sandbox/test")
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	return application, id
}

// Whoever asks a second time queues nothing: the runs are looked for under the split run's lock.
func TestFollowersAreQueuedOnce(t *testing.T) {
	t.Parallel()
	application, id := prepared(t)
	parent, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	needed := parent.PartRuns(parent.Commit)[0]
	needed.ParentRun = &parent.ID
	insertion := model.Insertion{Runs: parent.FollowerRuns(parent.Recipe.Parts[1], parent.Commit), Needs: []model.Run{needed}}
	var queued [2][]model.Run
	var asked sync.WaitGroup
	for index := range queued {
		asked.Go(func() {
			runs, err := application.Runs.InsertFollowers(context.WithoutCancel(t.Context()), id, []model.Insertion{insertion})
			assert.NoError(t, err)
			queued[index] = runs
		})
	}

	asked.Wait()

	require.Len(t, append(queued[0], queued[1]...), 2)
	require.Len(t, partsOfRun(t, application, id), 4)
}

func TestACancelledSplitRunQueuesNoFollower(t *testing.T) {
	t.Parallel()
	application, id := prepared(t)
	_, err := application.Runs.Abort(t.Context(), id, "cancelled")
	require.NoError(t, err)

	require.NoError(t, newMerger(t, application).Settle(t.Context(), id))

	require.Len(t, partsOfRun(t, application, id), 2)
}

func TestACancelAfterTheFollowersWereQueuedEndsThem(t *testing.T) {
	t.Parallel()
	application, id := prepared(t)
	merger := newMerger(t, application)
	require.NoError(t, merger.Settle(t.Context(), id))
	_, err := application.Runs.Abort(t.Context(), id, "cancelled")
	require.NoError(t, err)

	require.NoError(t, merger.Settle(t.Context(), id))

	require.Equal(t, model.RunStateCancelled, partsOfRun(t, application, id)["service 2/2"].State)
}

// The files come from the split run's own green part at the tree it gave it, or from none.
func TestFilesOfAnotherTreeAreGivenToNoFollower(t *testing.T) {
	t.Parallel()
	application, id := prepared(t)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET tree_hash = $1 WHERE parent_run = $2 AND part = 'build'", "0000000000000000000000000000000000000000", id)
	require.NoError(t, err)

	require.NoError(t, newMerger(t, application).Settle(t.Context(), id))

	run, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, "service not run: the files of build are not this run's", run.Summary)
	require.Len(t, partsOfRun(t, application, id), 2)
}

// A follower is given what the preparing part ended with, or nothing.
func TestFilesOtherThanThePartEndedWithAreGivenToNoFollower(t *testing.T) {
	t.Parallel()
	application, id := prepared(t)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET files_manifest = $1 WHERE parent_run = $2 AND part = 'build'", "2:00", id)
	require.NoError(t, err)

	require.NoError(t, newMerger(t, application).Settle(t.Context(), id))

	run, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, "service not run: the record holds other files of build than it ended with", run.Summary)
	require.Len(t, partsOfRun(t, application, id), 2)
}

// A follower's verdict is found again for the same tree and the same files (B74, B168).
func TestAGreenFollowerAnswersFromTheRecord(t *testing.T) {
	t.Parallel()
	split := startFollowed(t, nil, buildsAndTests()...)
	split.release()
	require.Equal(t, "3 parts green", awaitEnd(t, split.application, split.id).Summary)
	first, err := split.application.Runs.ByID(t.Context(), split.id)
	require.NoError(t, err)

	again := awaitEnd(t, split.application, requestRef(t, split.application, first.Commit))

	require.Equal(t, "3 parts green, 3 from the record", again.Summary)
}
