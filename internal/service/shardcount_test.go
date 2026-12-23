package service_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// A part with a target runs in all its shards until there is a record, then in as many as the
// record says, and a tree judged before keeps the count it had (B135).
func TestAPartsShardsFollowItsRecordedTimesAndATreeKeepsItsCount(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, commit := splitProject(t, application, api.RecipePart{Name: "unit", Shards: new(4), TargetSeconds: new(45)})
	shards := func(run uuid.UUID) []string {
		parts, err := application.Runs.Parts(t.Context(), run)
		require.NoError(t, err)
		labels := make([]string, len(parts))
		for index, part := range parts {
			labels[index] = part.PartLabel()
		}
		return labels
	}
	green := func(run uuid.UUID) uuid.UUID {
		ended := awaitEnd(t, application, run)
		require.Equal(t, model.VerdictGreen, ended.Verdict, ended.Summary)
		return run
	}

	first := green(requestRef(t, application, commit))
	assert.Equal(t, []string{"unit 1/4", "unit 2/4", "unit 3/4", "unit 4/4"}, shards(first), "no record")

	second := green(requestRef(t, application, changedTree(t, application, project, "changed")))
	assert.Equal(t, []string{"unit 1/2", "unit 2/2"}, shards(second), "the shards took no time at all, half as many in one step")

	again := green(requestRef(t, application, commit))
	assert.Equal(t, shards(first), shards(again), "the same tree keeps its count")
	for label, part := range partsOfRun(t, application, again) {
		assert.NotNil(t, part.AnsweredFrom, label)
	}
}

// A part with inputs keeps the count of the tree it is keyed by, its own (B141): a change
// beside its inputs leaves it, and its shards are answered from the record.
func TestAPartWithInputsKeepsTheCountOfItsOwnTree(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, commit := splitProject(t, application, api.RecipePart{Name: "unit", Shards: new(4), TargetSeconds: new(45), Inputs: []string{"main.go"}})
	first := requestRef(t, application, commit)
	require.Equal(t, model.VerdictGreen, awaitEnd(t, application, first).Verdict)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET started_at = finished_at - interval '5 seconds' WHERE parent_run = $1", first)
	require.NoError(t, err)

	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Write("notes.txt", "beside the inputs\n")
	beside := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(project), beside+":refs/bases/beside")
	second := requestRef(t, application, beside)
	require.Equal(t, model.VerdictGreen, awaitEnd(t, application, second).Verdict)

	parts := partsOfRun(t, application, second)
	require.Len(t, parts, 4)
	for label, part := range parts {
		assert.NotNil(t, part.AnsweredFrom, label)
	}
}

// A part that ran whole and timed out, before it had shards, has no count in its record: it must
// not hide the higher counts that failed since.
func TestAWholeRunThatFailedHidesNoFailedCount(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, commit := splitProject(t, application, api.RecipePart{Name: "unit", Shards: new(8), TargetSeconds: new(45)})
	run := func(commit string) (uuid.UUID, int) {
		id := requestRef(t, application, commit)
		awaitEnd(t, application, id)
		parts, err := application.Runs.Parts(t.Context(), id)
		require.NoError(t, err)
		return id, len(parts)
	}
	record := func(statement string, arguments ...any) {
		_, err := application.Pool.Exec(t.Context(), statement, arguments...)
		require.NoError(t, err)
	}
	first, shards := run(commit)
	require.Equal(t, 8, shards)
	record("UPDATE runs SET started_at = finished_at - interval '5 seconds' WHERE parent_run = $1", first)
	second, shards := run(changedTree(t, application, project, "failing"))
	require.Equal(t, 4, shards)
	const timedOut = "UPDATE runs SET verdict = 'red', exit_code = 1, timed_out = true, "
	record(timedOut+"shard_index = NULL, shard_total = NULL WHERE parent_run = $1 AND shard_index = 1", second)
	record(timedOut+"shard_total = 5 WHERE parent_run = $1 AND shard_index = 2", second)

	_, shards = run(changedTree(t, application, project, "after"))

	assert.Equal(t, 6, shards, "above the 5 that did not finish")
}

// changedTree pushes a commit of another tree, named, and answers it.
func changedTree(t *testing.T, application *testapplication.Application, project uuid.UUID, name string) string {
	t.Helper()
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main // "+name+"\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(project), commit+":refs/bases/"+name)
	return commit
}

// Only split runs that say something about a count are read: every shard green, or one that did
// not finish, of the part's command of now. A tree's count does not stand once its run failed.
func TestAPartsShardsFollowOnlyWhatTheRecordSays(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, commit := splitProject(t, application, api.RecipePart{Name: "unit", Shards: new(8), TargetSeconds: new(45)})
	count := func(commit string) (uuid.UUID, int) {
		run := requestRef(t, application, commit)
		awaitEnd(t, application, run)
		parts, err := application.Runs.Parts(t.Context(), run)
		require.NoError(t, err)
		return run, len(parts)
	}
	record := func(statement string, arguments ...any) {
		_, err := application.Pool.Exec(t.Context(), statement, arguments...)
		require.NoError(t, err)
	}
	const fiveSeconds = "UPDATE runs SET started_at = finished_at - interval '5 seconds' WHERE parent_run = $1"
	// every other split run's shards leave the record's window
	const aged = "UPDATE runs SET started_at = now() - interval '40 days', finished_at = now() - interval '40 days' WHERE parent_run <> $1"

	first, shards := count(commit)
	require.Equal(t, 8, shards)
	record(fiveSeconds, first)
	record("UPDATE runs SET verdict = 'red', exit_code = 1 WHERE parent_run = $1 AND shard_index = 1", first)
	_, shards = count(changedTree(t, application, project, "incomplete"))
	assert.Equal(t, 8, shards, "a split run with a shard that did not execute green says nothing")
	record("UPDATE runs SET verdict = 'green', exit_code = 0 WHERE parent_run = $1 AND shard_index = 1", first)
	record(aged, first)
	record("UPDATE runs SET finished_at = now() - interval '40 days' WHERE parent_run = $1 AND shard_index = 1", first)
	_, shards = count(changedTree(t, application, project, "partly"))
	assert.Equal(t, 8, shards, "a split run without all of its shards in the record says nothing")
	record("UPDATE runs SET finished_at = started_at + interval '5 seconds' WHERE parent_run = $1 AND shard_index = 1", first)
	record(aged, first)
	record("UPDATE runs SET command = '{just,other}' WHERE parent_run = $1", first)
	_, shards = count(changedTree(t, application, project, "other"))
	assert.Equal(t, 8, shards, "another command's times say nothing")
	record("UPDATE runs SET command = '{just,unit}' WHERE parent_run = $1", first)
	record(aged, first)

	tree := changedTree(t, application, project, "failing")
	second, shards := count(tree)
	require.Equal(t, 4, shards)
	record(fiveSeconds, second)
	record("UPDATE runs SET verdict = 'red', exit_code = 1, timed_out = true WHERE parent_run = $1 AND shard_index = 1", second)
	// the executor's own word for it, not one written into the record
	application.Execution.Sandboxes.SetScript(testapplication.Ends(model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137}))
	_, shards = count(tree)
	assert.Equal(t, 5, shards, "the tree's run timed out: not its count, and above it")
	application.Execution.Sandboxes.SetScript(testapplication.Exits("ok\n", 0))
	_, shards = count(tree)
	assert.Equal(t, 6, shards, "killed for memory is a failed count too")

	// the failed runs leave the window of the times, not the memory of the counts that failed
	record(aged, first)
	_, shards = count(changedTree(t, application, project, "later"))
	assert.Equal(t, 6, shards, "above the highest count that did not finish, however old")
	record("UPDATE runs SET command = '{just,other}' WHERE timed_out OR summary = $1", model.SummaryKilledForMemory)
	record(aged, first)
	_, shards = count(changedTree(t, application, project, "renewed"))
	assert.Equal(t, 4, shards, "a changed command begins anew")
}

// The project's limit of runs at once bounds a part's shards too (B135, B139).
func TestAPartsShardsStayWithinTheProjectsLimit(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	project, commit := splitProject(t, application, api.RecipePart{Name: "unit", Shards: new(4), TargetSeconds: new(45)})
	_, err := application.Pool.Exec(t.Context(), "UPDATE projects SET maximum_running = 2 WHERE id = $1", project)
	require.NoError(t, err)

	run := requestRef(t, application, commit)
	require.Equal(t, model.VerdictGreen, awaitEnd(t, application, run).Verdict)

	parts, err := application.Runs.Parts(t.Context(), run)
	require.NoError(t, err)
	require.Len(t, parts, 2)
}
