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
	"github.com/govengers/builder/pkg/apiclient"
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
	log := logOf(t, split.application, split.id)
	require.Contains(t, log, "[builder] 2 parts: build, slow; service waits for build\n")
	require.Contains(t, log, "[builder] then service 1/2, service 2/2\n")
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
	require.Equal(t, "service not run: build is red; 1 of 2 parts red: build", run.Summary)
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
	_, err = application.Pool.Exec(t.Context(), "UPDATE runs SET part_merged_at = now() WHERE parent_run = $1 AND part = 'build'", id)
	require.NoError(t, err)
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

// A recipe with needs is taken at a project's creation and by a change of it, and is stored whole.
func TestARecipeWithNeedsIsTakenByBothRoutes(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	client := application.Client(t, testapplication.AdminKey)
	needing := []api.Recipe{{Name: "check", TimeoutSeconds: 600, Kind: api.RecipeKindCheck, Parts: []api.RecipePart{
		{Name: "build", Command: []string{"true"}, Outputs: []string{"out"}}, {Name: "service", Command: []string{"true"}, Needs: []string{"build"}},
	}}}
	stored := func(name string) []string {
		project, err := client.GetProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: name})
		require.NoError(t, err)
		require.Len(t, project.Recipes, 1)
		require.Len(t, project.Recipes[0].Parts, 2)
		return project.Recipes[0].Parts[1].Needs
	}

	_, err := client.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: needing}, nil)
	require.NoError(t, err)
	_, err = client.CreateProject(t.Context(), api.CreateProjectRequest{Name: "other", Image: "example.com/sandbox:1"}, nil)
	require.NoError(t, err)
	_, err = client.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "other"}, api.UpdateProjectRequest{Recipes: needing}, nil)
	require.NoError(t, err)

	require.Equal(t, []string{"build"}, stored("builder"))
	require.Equal(t, []string{"build"}, stored("other"))
}

// A follower whose record lost one of its inputs, or holds other bytes or another mode for it,
// ends its split run errored before it runs (B168).
func TestAFollowerThatWasNotGivenAllItsFilesEndsTheSplitRun(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]string{
		"an input lost": "part_files #- '{inputs,0}'",
		"other bytes":   "jsonb_set(part_files, '{inputs,0,sha256}', '\"00\"')",
		"another mode":  "jsonb_set(part_files, '{inputs,0,executable}', 'true')",
	} {
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
		parts := buildsAndTests()
		parts[0].Outputs = []string{"sandbox/*"}
		_, commit := splitProject(t, application, append(parts, api.RecipePart{Name: "lint"})...)
		id, first := queuedSplit(t, application, commit)
		keepFile(t, application, first[0].ID, "sandbox/test")
		keepFile(t, application, first[0].ID, "sandbox/more")
		finishPart(t, application, first[0], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
		require.NoError(t, newMerger(t, application).Settle(t.Context(), id))
		require.Len(t, partsOfRun(t, application, id), 4, name)
		_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET part_files = "+change+" WHERE parent_run = $1 AND part = 'service' AND shard_index = 2", id)
		require.NoError(t, err, name)

		require.NoError(t, newMerger(t, application).Settle(t.Context(), id))

		run, err := application.Runs.ByID(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, "service not run: it was not given all the files of build", run.Summary, name)
		require.True(t, partsOfRun(t, application, id)["service 2/2"].State.Ended(), name)
	}
}

// A follower's own output may have the name of a file it was given: an answered follower still
// hands it to the closing part.
func TestAnAnsweredFollowersOutputNamedAsItsInputReachesTheClosingPart(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	build, service := make(chan uuid.UUID, 1), make(chan uuid.UUID, 1)
	releaseBuild, releaseService := make(chan struct{}), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{
		"build": held(build, releaseBuild), "service": held(service, releaseService),
		"cover": testapplication.Exits("too little\n", 1),
	}))
	commit := closingProject(t, application,
		api.RecipePart{Name: "build", Outputs: []string{"sandbox/test"}},
		api.RecipePart{Name: "service", Needs: []string{"build"}, Outputs: []string{"inputs/..."}})
	id := requestRef(t, application, commit)
	keepFile(t, application, <-build, "sandbox/test")
	close(releaseBuild)
	follower := <-service
	// what the follower's upload of its own output does to the row it was given under that name
	_, err := application.Pool.Exec(t.Context(), "UPDATE run_blobs SET transient = false WHERE run_id = $1 AND name = 'inputs/build/sandbox/test'", follower)
	require.NoError(t, err)
	close(releaseService)
	first := awaitEnd(t, application, id)
	require.Equal(t, model.VerdictRed, first.Verdict, first.Summary)

	again := awaitEnd(t, application, requestRef(t, application, commit))

	require.Equal(t, model.VerdictRed, again.Verdict, again.Summary)
	parts := partsOfRun(t, application, again.ID)
	require.NotNil(t, parts["service"].AnsweredFrom)
	require.Equal(t, partsOfRun(t, application, id)["closing"].Files.Inputs, parts["closing"].Files.Inputs)
	require.Len(t, parts["closing"].Files.Inputs, 1)
}

// A closing part that was not given all the parts ended with ends its split run errored also
// after it was queued, at every later settlement and recovery (B140).
func TestAClosingPartThatWasNotGivenAllItsFilesEndsTheSplitRun(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]string{
		"all inputs lost": "NULL",
		"other bytes":     "jsonb_set(part_files, '{inputs,0,sha256}', '\"00\"')",
	} {
		application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
		commit := closingProject(t, application, api.RecipePart{Name: "lint", Outputs: []string{"lint.txt"}}, api.RecipePart{Name: "unit"})
		id, parts := queuedSplit(t, application, commit)
		keepFile(t, application, parts[0].ID, "lint.txt")
		for _, part := range parts {
			finishPart(t, application, part, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
		}
		require.NoError(t, newMerger(t, application).Settle(t.Context(), id))
		require.Len(t, partsOfRun(t, application, id), 3, name)
		_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET part_files = "+change+" WHERE parent_run = $1 AND part = 'closing'", id)
		require.NoError(t, err, name)

		_, err = newMerger(t, application).Recover(t.Context())
		require.NoError(t, err, name)

		run, err := application.Runs.ByID(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, "closing not run: it was not given all the files of the parts", run.Summary, name)
		require.True(t, partsOfRun(t, application, id)["closing"].State.Ended(), name)
	}
}

// A closing part that was not given its files is not answered from the record: not even by an
// earlier run of its own that had none.
func TestAClosingPartWithoutItsFilesIsNotAnsweredFromTheRecord(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"lint": held(started, release)}))
	commit := closingProject(t, application, api.RecipePart{Name: "lint", Outputs: []string{"lint.txt"}})
	// what a database that lost the closing part's files does to every closing run queued from now
	_, err := application.Pool.Exec(t.Context(), `CREATE FUNCTION lose_inputs() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.part_files := NULL; RETURN NEW; END $$;
CREATE TRIGGER lose_inputs BEFORE INSERT ON runs FOR EACH ROW WHEN (NEW.part = 'closing') EXECUTE FUNCTION lose_inputs()`)
	require.NoError(t, err)
	first := requestRef(t, application, commit)
	keepFile(t, application, <-started, "lint.txt")
	close(release)
	require.Equal(t, model.VerdictErrored, awaitEnd(t, application, first).Verdict)
	require.Equal(t, model.VerdictGreen, awaitEnd(t, application, partsOfRun(t, application, first)["closing"].ID).Verdict)
	application.Execution.Sandboxes.SetScript(byPart(nil))

	second := awaitEnd(t, application, requestRef(t, application, commit))

	require.Equal(t, "closing not run: it was not given all the files of the parts", second.Summary)
	require.Nil(t, partsOfRun(t, application, second.ID)["closing"].AnsweredFrom)
}
