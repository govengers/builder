package service_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// closingProject is splitProject with a closing part after the parts, running "just cover".
func closingProject(t *testing.T, application *testapplication.Application, parts ...api.RecipePart) string {
	t.Helper()
	_, commit := seededClosingProject(t, application, parts...)
	return commit
}

// seededClosingProject is closingProject that answers the project's id too.
func seededClosingProject(t *testing.T, application *testapplication.Application, parts ...api.RecipePart) (uuid.UUID, string) {
	t.Helper()
	for index := range parts {
		parts[index].Command = []string{"just", parts[index].Name}
	}
	return seededProject(t, application, api.Recipe{
		Name: "check", Parts: parts, Closing: &api.RecipeClosing{Command: []string{"just", "cover"}}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck,
	})
}

// keepFile records a file of a part's run as its agent's upload would, its bytes stored for the
// run's project, and answers their sha256.
func keepFile(t *testing.T, application *testapplication.Application, run uuid.UUID, name string) string {
	t.Helper()
	recorded, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte("profile")))
	directory := filepath.Join(application.Execution.DataDirectory, "blobs", recorded.ProjectID.String())
	require.NoError(t, os.MkdirAll(directory, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, hash), []byte("profile"), 0o600))
	_, err = application.Pool.Exec(t.Context(), "INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, $2, $3, 7, false, false)", run, name, hash)
	require.NoError(t, err)
	return hash
}

// The closing part runs once every other part is merged and green, and its verdict is merged like
// theirs (B140).
func TestTheClosingPartRunsAfterTheGreenParts(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"cover": testapplication.Exits("too little\n", 1)}))
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Shards: new(2)})

	id := requestRef(t, application, commit)
	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictRed, run.Verdict)
	require.Equal(t, "1 of 4 parts red: closing", run.Summary)
	require.Equal(t, commit, partsOfRun(t, application, id)["closing"].Commit)
	log := logOf(t, application, id)
	for _, part := range []string{"lint", "unit 1/2", "unit 2/2"} {
		require.Less(t, strings.Index(log, "[builder] ok "+part+" "), strings.Index(log, "[builder] RED closing "), log)
	}
	require.Contains(t, log, "too little", "a failed closing part's log is in the split run's")
}

// A red part keeps the closing part from starting, and the summary and the log say so (B140).
func TestARedPartStartsNoClosingPart(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"lint": testapplication.Exits("findings\n", 1)}))
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})

	id := requestRef(t, application, commit)
	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictRed, run.Verdict)
	require.Equal(t, "closing not run: lint is red; 1 of 2 parts red: lint", run.Summary)
	require.Len(t, partsOfRun(t, application, id), 2)
	require.Contains(t, logOf(t, application, id), "[builder] closing not run: lint is red\n")
}

// The closing part's run is given the parts' files under their names and holds them itself, and
// is recorded under a policy that says which (B140).
func TestTheClosingPartIsGivenThePartsFiles(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(started, release)}))
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	id := requestRef(t, application, commit)
	unit := <-started
	hash := keepFile(t, application, unit, "cover.out")
	close(release)
	awaitEnd(t, application, id)

	parts := partsOfRun(t, application, id)
	require.Equal(t, []string{"cover.out"}, parts["unit"].Files.Outputs)
	closing := parts["closing"]
	require.Equal(t, []model.PartInput{{Name: "unit/cover.out", SHA256: hash}}, closing.Files.Inputs)
	var size int64
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT bytes FROM run_blobs WHERE run_id = $1 AND name = $2", closing.ID, "inputs/unit/cover.out").Scan(&size))
	require.EqualValues(t, 7, size)
	require.NotEqual(t, parts["unit"].ExecutionPolicy, closing.ExecutionPolicy)
}

// Files over the closing part's bound end the split run errored with the bound named, and no
// closing part is queued (B140).
func TestFilesOverTheClosingPartsBoundEndTheSplitRun(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(started, release)}))
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"*"}})
	id := requestRef(t, application, commit)
	unit := <-started
	keepFile(t, application, unit, strings.Repeat("n", 1020))
	close(release)
	run := awaitEnd(t, application, id)

	require.Equal(t, model.VerdictErrored, run.Verdict)
	require.Equal(t, "closing not run: the name of an output of unit is over 1024 bytes", run.Summary)
	require.Len(t, partsOfRun(t, application, id), 1)
	require.Contains(t, logOf(t, application, id), run.Summary)
}

// A server that executes the runs itself moves no files between parts, so it refuses the run
// instead of ending a closing part without its inputs (B140).
func TestAServerThatExecutesRefusesFilesBetweenParts(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{RefuseFiles: true})
	commit := closingProject(t, application, api.RecipePart{Name: "unit"})

	_, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)

	require.ErrorContains(t, err, "400 invalid_request")
}

// Cancelling the split run while its closing part runs ends that part too (B138, B140).
func TestCancellingASplitRunEndsItsClosingPart(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	defer close(release)
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"cover": held(started, release)}))
	commit := closingProject(t, application, api.RecipePart{Name: "unit"})
	id := requestRef(t, application, commit)
	closing := <-started

	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)

	assert.Equal(t, model.RunStateCancelled, awaitEnd(t, application, id).State)
	assert.Equal(t, model.RunStateCancelled, awaitEnd(t, application, closing).State)
}

// A closing part that could not be judged makes the split run errored, never green (B140).
func TestAnErroredClosingPartMakesTheSplitRunErrored(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{
		"cover": func(context.Context, model.Job, io.Writer) model.Termination {
			return model.Termination{Kind: model.TerminationLost}
		},
	}))
	commit := closingProject(t, application, api.RecipePart{Name: "unit"})

	run := awaitEnd(t, application, requestRef(t, application, commit))

	assert.Equal(t, model.VerdictErrored, run.Verdict)
	assert.Contains(t, run.Summary, "closing")
}

// A server stopped after the last part was merged and before the closing part was queued queues
// it at its next start (B138, B140).
func TestARestartQueuesTheClosingPartOfMergedParts(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
	id, parts := queuedSplit(t, application, commit)
	for _, part := range parts {
		finishPart(t, application, part, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	}
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET part_merged_at = clock_timestamp() WHERE parent_run = $1", id)
	require.NoError(t, err)

	restart(t, application)

	run := awaitEnd(t, application, id)
	assert.Equal(t, model.VerdictGreen, run.Verdict)
	assert.Equal(t, "3 parts green", run.Summary)
	assert.Len(t, partsOfRun(t, application, id), 3)
}

// The closing part's run is recorded and answered like any part: a part answered from the record
// beside an executed one gives it the source's files, and the same files and tree answer the
// closing part too (B140, B144).
func TestPartsAnsweredFromTheRecordGiveTheClosingPartTheirSourcesFiles(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 1), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{
		"lint": testapplication.Exits("findings\n", 1), "unit": held(started, release),
	}))
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	first := requestRef(t, application, commit)
	hash := keepFile(t, application, <-started, "cover.out")
	close(release)
	require.Equal(t, model.VerdictRed, awaitEnd(t, application, first).Verdict)

	application.Execution.Sandboxes.SetScript(byPart(nil))
	second := awaitEnd(t, application, requestRef(t, application, commit))
	third := awaitEnd(t, application, requestRef(t, application, commit))

	require.Equal(t, model.VerdictGreen, second.Verdict)
	parts := partsOfRun(t, application, second.ID)
	require.NotNil(t, parts["unit"].AnsweredFrom)
	require.Nil(t, parts["lint"].AnsweredFrom)
	require.Nil(t, parts["closing"].AnsweredFrom)
	require.Equal(t, []model.PartInput{{Name: "unit/cover.out", SHA256: hash}}, parts["closing"].Files.Inputs)
	require.Equal(t, "3 parts green, 3 from the record", third.Summary)
	require.Equal(t, new(parts["closing"].ID), partsOfRun(t, application, third.ID)["closing"].AnsweredFrom)
}

// One slot is enough: the split run holds none, so its closing part never waits for it (B136).
func TestOneSlotWorksThroughPartsAndTheClosingPart(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Slots: 1})
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Shards: new(2)})

	run := awaitEnd(t, application, requestRef(t, application, commit))

	assert.Equal(t, "4 parts green", run.Summary)
}

// The closing part may run on another agent than the parts whose files it reads: the part's
// assignment names its outputs, the closing part's the files by hash (B140, B144).
func TestTheClosingPartRunsOnAnotherAgent(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, firstKey := application.IssueAgentKey(t, "agent-1")
	first := application.DialAgent(t, testapplication.AgentDial{Key: firstKey})
	first.Hello(testapplication.NewHello())
	first.Capacity(1, 1, 0)
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	id := requestRef(t, application, commit)

	var unit, closing protocol.Assign
	first.Read(protocol.TypeAssign, &unit)
	require.Equal(t, []string{"cover.out"}, unit.Outputs)
	require.Empty(t, unit.Inputs)
	hash := keepFile(t, application, unit.Assignment, "cover.out")
	_, secondKey := application.IssueAgentKey(t, "agent-2")
	second := application.DialAgent(t, testapplication.AgentDial{Key: secondKey})
	second.Hello(testapplication.NewHello())
	second.Capacity(1, 1, 0)
	first.Capacity(0, 0, unit.Seq) // it takes no further run
	finishGreen(first, unit)
	second.Read(protocol.TypeAssign, &closing)
	require.Equal(t, []model.PartInput{{Name: "unit/cover.out", SHA256: hash}}, closing.Inputs)
	require.Empty(t, closing.Outputs)
	finishGreen(second, closing)

	assert.Equal(t, "2 parts green", awaitEnd(t, application, id).Summary)
}

// finishGreen reports the assignment ended green with an empty log.
func finishGreen(agent *testapplication.FakeAgent, assign protocol.Assign) {
	exit := 0
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence})
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, Digest: "sha256:" + strings.Repeat("0", 64),
	})
}

// A part whose source run had its files removed is not answered from it: it executes again and
// gives the closing part its own files (B75, B140).
func TestASourceWithoutItsFilesDoesNotAnswerAPart(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	// run requests the commit and keeps the file its part declares, as an agent's upload would
	run := func() model.Run {
		started, release := make(chan uuid.UUID, 1), make(chan struct{})
		application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(started, release)}))
		id := requestRef(t, application, commit)
		keepFile(t, application, testapplication.Receive(t, started, testapplication.AwaitDeadline, "the part's start"), "cover.out")
		close(release)
		return awaitEnd(t, application, id)
	}
	require.Equal(t, model.VerdictGreen, run().Verdict)
	_, err := application.Execution.HousekeepingRecords.MarkPruned(t.Context(), 0, 10, func([]uuid.UUID) {})
	require.NoError(t, err)

	again := run()

	require.Equal(t, "2 parts green", again.Summary, "nothing from the record")
}

// The files go through the server's own routes, by the agent's own client: eight shards put their
// cover profiles, and the closing part's agent reads each back by the hash its assignment names,
// so what it merges under one mode line is what the shards wrote (B140, B144).
func TestTheClosingPartFetchesWhatTheShardsPut(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(8, 8, 0)
	files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{ServerURL: application.Server.URL, Key: key})
	require.NoError(t, err)
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Shards: new(8), Outputs: []string{"cover.out"}})
	id := requestRef(t, application, commit)
	directory := t.TempDir()

	shards := make([]protocol.Assign, 8)
	for index := range shards {
		agent.Read(protocol.TypeAssign, &shards[index])
	}
	merged := []string{}
	for _, assign := range shards {
		block := "example.com/a/a.go:" + strconv.Itoa(assign.Shard.Index) + ".1,9.2 1 1"
		profile := filepath.Join(directory, "cover-"+strconv.Itoa(assign.Shard.Index))
		require.NoError(t, os.WriteFile(profile, []byte("mode: set\n"+block+"\n"), 0o600))
		_, err := files.Put(t.Context(), assign.Assignment, "cover.out", profile, false)
		require.NoError(t, err)
		merged = append(merged, block)
		finishGreen(agent, assign)
	}
	agent.Capacity(8, 8, shards[7].Seq) // its slots free again
	var closing protocol.Assign
	agent.Read(protocol.TypeAssign, &closing)
	require.Len(t, closing.Inputs, 8)
	fetched := []string{}
	for index, input := range closing.Inputs {
		require.Equal(t, "unit/"+strconv.Itoa(index+1)+"/cover.out", input.Name)
		destination := filepath.Join(directory, "input")
		require.NoError(t, files.Get(t.Context(), closing.Assignment, input.SHA256, destination, input.Executable))
		content, err := fs.ReadFile(os.DirFS(directory), "input")
		require.NoError(t, err)
		block, found := strings.CutPrefix(string(content), "mode: set\n")
		require.True(t, found)
		fetched = append(fetched, strings.TrimSuffix(block, "\n"))
	}
	finishGreen(agent, closing)

	assert.ElementsMatch(t, merged, fetched)
	assert.Equal(t, "9 parts green", awaitEnd(t, application, id).Summary)
}

// The server refuses a file over its bound, and the agent's client says which refusal it is, so
// the part ends red for it (B140, B144).
func TestTheServerRefusesAFileOverItsBound(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, BlobBounds: model.BlobBounds{FileBytes: 4, RunBytes: 100},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{ServerURL: application.Server.URL, Key: key})
	require.NoError(t, err)
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	requestRef(t, application, commit)
	var unit protocol.Assign
	agent.Read(protocol.TypeAssign, &unit)
	path := filepath.Join(t.TempDir(), "cover.out")
	require.NoError(t, os.WriteFile(path, []byte("mode: set\n"), 0o600))

	_, err = files.Put(t.Context(), unit.Assignment, "cover.out", path, false)

	require.ErrorIs(t, err, hostshare.ErrFileTooLarge)
}

// A source whose files lost a row or their bytes, its log still there, answers nothing: the part
// executes again (B140).
func TestASourceThatLostAFileDoesNotAnswerAPart(t *testing.T) {
	t.Parallel()
	stored := func(application *testapplication.Application, source model.Run, hash string) string {
		return filepath.Join(application.Execution.DataDirectory, "blobs", source.ProjectID.String(), hash)
	}
	for name, lose := range map[string]func(t *testing.T, application *testapplication.Application, source model.Run, hash string){
		"its rows": func(t *testing.T, application *testapplication.Application, source model.Run, _ string) {
			_, err := application.Pool.Exec(t.Context(), "DELETE FROM run_blobs WHERE run_id = $1", source.ID)
			require.NoError(t, err)
		},
		"one of a pattern's files": func(t *testing.T, application *testapplication.Application, source model.Run, _ string) {
			_, err := application.Pool.Exec(t.Context(), "DELETE FROM run_blobs WHERE run_id = $1 AND name = 'b.out'", source.ID)
			require.NoError(t, err)
		},
		"its bytes": func(t *testing.T, application *testapplication.Application, source model.Run, hash string) {
			require.NoError(t, os.Remove(stored(application, source, hash)))
		},
		"another executable flag": func(t *testing.T, application *testapplication.Application, source model.Run, _ string) {
			_, err := application.Pool.Exec(t.Context(), "UPDATE run_blobs SET executable = true WHERE run_id = $1 AND name = 'b.out'", source.ID)
			require.NoError(t, err)
		},
		"a part of its bytes": func(t *testing.T, application *testapplication.Application, source model.Run, hash string) {
			require.NoError(t, os.Truncate(stored(application, source, hash), 0))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.New(t, postgres)
			started, release := make(chan uuid.UUID, 2), make(chan struct{})
			application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(started, release)}))
			commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"*.out"}})
			first := requestRef(t, application, commit)
			unit := <-started
			hash := keepFile(t, application, unit, "a.out")
			keepFile(t, application, unit, "b.out")
			close(release)
			require.Equal(t, model.VerdictGreen, awaitEnd(t, application, first).Verdict)
			lose(t, application, partsOfRun(t, application, first)["unit"], hash)

			second := awaitEnd(t, application, requestRef(t, application, commit))

			assert.Nil(t, partsOfRun(t, application, second.ID)["unit"].AnsweredFrom)
		})
	}
}

// More files than a run holds were not all read when it was judged: nothing is answered from it,
// whatever is still there (B140).
func TestASourceWithTooManyFilesDoesNotAnswerAPart(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	started, release := make(chan uuid.UUID, 2), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(started, release)}))
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"*.out"}})
	first := requestRef(t, application, commit)
	unit := <-started
	hash := keepFile(t, application, unit, "a.out")
	_, err := application.Pool.Exec(t.Context(), `INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient)
		SELECT $1, 'more/' || number, $2, 7, false, false FROM generate_series(1, $3) AS number`, unit, hash, model.MaximumRunFiles)
	require.NoError(t, err)
	close(release)
	awaitEnd(t, application, first) // errored: the closing part takes no 10 000 files
	require.Equal(t, model.VerdictGreen, partsOfRun(t, application, first)["unit"].Verdict)

	second := awaitEnd(t, application, requestRef(t, application, commit))

	assert.Nil(t, partsOfRun(t, application, second.ID)["unit"].AnsweredFrom)
}

// A split run that moves files, left waiting or running by a server that ran agents, ends errored
// when a server that executes itself recovers it, never green (B140).
func TestAServerThatExecutesEndsSplitRunsThatMoveFiles(t *testing.T) {
	t.Parallel()
	for name, parts := range map[string][]api.RecipePart{
		"outputs": {{Name: "lint"}, {Name: "unit", Outputs: []string{"cover.out"}}},
		"closing": {{Name: "lint"}, {Name: "unit"}},
	} {
		for _, queued := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s queued=%t", name, queued), func(t *testing.T) {
				t.Parallel()
				application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
				commit := closingProject(t, application, slices.Clone(parts)...)
				var id uuid.UUID
				if queued {
					id, _ = queuedSplit(t, application, commit)
				} else {
					requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
					require.NoError(t, err)
					id = requested.ID
				}
				service.ServerExecutes(application.Runs)

				restart(t, application)

				run := awaitEnd(t, application, id)
				assert.Equal(t, model.VerdictErrored, run.Verdict)
				assert.Equal(t, model.SummaryMovesFiles, run.Summary)
				for name, part := range partsOfRun(t, application, id) {
					assert.Equal(t, model.RunStateCancelled, awaitEnd(t, application, part.ID).State, name)
				}
			})
		}
	}
}

// One that still waits for its first push has no commit a verdict could be of: it ends cancelled
// with the same summary, and the server starts (B66, B140).
func TestAServerThatExecutesCancelsASplitRunThatStillWaitsForItsPush(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	closingProject(t, application, api.RecipePart{Name: "unit"})
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	service.ServerExecutes(application.Runs)

	restart(t, application)

	run := awaitEnd(t, application, requested.ID)
	assert.Equal(t, model.RunStateCancelled, run.State)
	assert.Equal(t, model.SummaryMovesFiles, run.Summary)
}

// Cancelling while the closing part waits for a slot ends it cancelled (B138, B140).
func TestCancellingEndsAQueuedClosingPart(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(1, 1, 0)
	commit := closingProject(t, application, api.RecipePart{Name: "unit"})
	id := requestRef(t, application, commit)
	var unit protocol.Assign
	agent.Read(protocol.TypeAssign, &unit)
	agent.Capacity(0, 0, unit.Seq) // no slot for another run
	finishGreen(agent, unit)
	require.Eventually(t, func() bool {
		return partsOfRun(t, application, id)["closing"].State == model.RunStateQueued
	}, testapplication.AwaitDeadline, 20*time.Millisecond)

	_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: id}, nil)
	require.NoError(t, err)

	assert.Equal(t, model.RunStateCancelled, awaitEnd(t, application, id).State)
	assert.Equal(t, model.RunStateCancelled, awaitEnd(t, application, partsOfRun(t, application, id)["closing"].ID).State)
}

// A part that ended longer ago than the retention keeps its files while its split run is open
// (B75, B140): the closing part is still to be given them, also those of a part with inputs, whose
// commit no other open run names.
func TestHousekeepingKeepsTheFilesOfAnOpenSplitRunsParts(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	unitStarted, unitRelease := make(chan uuid.UUID, 1), make(chan struct{})
	slowStarted, slowRelease := make(chan uuid.UUID, 1), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{
		"unit": held(unitStarted, unitRelease), "slow": held(slowStarted, slowRelease),
	}))
	project, _ := seededClosingProject(t, application,
		api.RecipePart{Name: "unit", Inputs: []string{"main.go"}, Outputs: []string{"cover.out"}}, api.RecipePart{Name: "slow"})
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Write("other.txt", "not an input\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(project), commit+":refs/bases/two-files")
	id := requestRef(t, application, commit)
	unit := <-unitStarted
	hash := keepFile(t, application, unit, "cover.out")
	close(unitRelease)
	<-slowStarted
	awaitEnd(t, application, unit)

	_, err := application.Pool.Exec(t.Context(), "UPDATE run_files SET ended_at = now() - interval '40 days' WHERE run_id = $1", unit)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Housekeeping.Pass(t.Context()))
	close(slowRelease)

	run := awaitEnd(t, application, id)
	require.Equal(t, model.VerdictGreen, run.Verdict, logOf(t, application, id))
	require.Equal(t, []model.PartInput{{Name: "unit/cover.out", SHA256: hash}}, partsOfRun(t, application, id)["closing"].Files.Inputs)
}

// Files removed over the total are gone for the record as for an answer: the run that had them
// answers no part again, also for an answer that chose it before the removal (B144).
func TestASourceWhoseFilesWentOverTheTotalAnswersNoPart(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	run := func() model.Run {
		started, release := make(chan uuid.UUID, 1), make(chan struct{})
		application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(started, release)}))
		id := requestRef(t, application, commit)
		keepFile(t, application, testapplication.Receive(t, started, testapplication.AwaitDeadline, "the part's start"), "cover.out")
		close(release)
		return awaitEnd(t, application, id)
	}
	first := run()
	require.Equal(t, model.VerdictGreen, first.Verdict)
	trim, err := application.Execution.BlobSweeper.RemoveOverTotal(t.Context(), 0)
	require.NoError(t, err)
	require.NotEmpty(t, trim.Runs)

	var marked int
	require.NoError(t, application.Pool.QueryRow(t.Context(),
		"SELECT count(*) FROM run_files WHERE run_id = ANY($1) AND blobs_removed_at IS NOT NULL", trim.Runs).Scan(&marked))
	require.Equal(t, len(trim.Runs), marked, "what an answer's transaction reads before it takes a source's files")

	again := run()

	require.Equal(t, "2 parts green", again.Summary, "nothing from the record")
}

// A part that ended keeps its files over any total while its split run is open: the closing part
// is still to be given them (B144, B140). Once the split run ended they go like any other.
func TestAPartsFilesStayUntilItsSplitRunEnded(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	unit, lint := make(chan uuid.UUID, 1), make(chan uuid.UUID, 1)
	releaseUnit, releaseLint := make(chan struct{}), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(unit, releaseUnit), "lint": held(lint, releaseLint)}))
	id := requestRef(t, application, commit)
	part := testapplication.Receive(t, unit, testapplication.AwaitDeadline, "the unit part's start")
	keepFile(t, application, part, "cover.out")
	close(releaseUnit)
	awaitEnd(t, application, part)

	trim, err := application.Execution.BlobSweeper.RemoveOverTotal(t.Context(), 0)
	require.NoError(t, err)
	require.Empty(t, trim.Runs)
	named, open, err := application.Execution.BlobSweeper.NamedBytes(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, len("profile"), named)
	require.EqualValues(t, len("profile"), open, "held by a part whose split run has not ended")

	close(releaseLint)
	require.Equal(t, model.VerdictGreen, awaitEnd(t, application, id).Verdict)
	trim, err = application.Execution.BlobSweeper.RemoveOverTotal(t.Context(), 0)
	require.NoError(t, err)
	// within its 24 hours too: it serves only a later answer from the record by now (B144)
	require.Contains(t, trim.Runs, part)
	named, open, err = application.Execution.BlobSweeper.NamedBytes(t.Context())
	require.NoError(t, err)
	require.Zero(t, named)
	require.Zero(t, open)
}

// A part's files are kept a day after its split run ended, then they go, and a run of the same tree
// executes the part again instead of answering it (B140).
func TestAPartsFilesGoADayAfterItsSplitRunEnded(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	commit := closingProject(t, application, api.RecipePart{Name: "unit", Outputs: []string{"cover.out"}})
	run := func() model.Run {
		started, release := make(chan uuid.UUID, 1), make(chan struct{})
		application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"unit": held(started, release)}))
		id := requestRef(t, application, commit)
		keepFile(t, application, testapplication.Receive(t, started, testapplication.AwaitDeadline, "the part's start"), "cover.out")
		close(release)
		return awaitEnd(t, application, id)
	}
	first := run()
	require.Equal(t, model.VerdictGreen, first.Verdict)
	files := func() (rows int) {
		require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM run_blobs").Scan(&rows))
		return rows
	}

	endedAgo(t, application, first.ID, 23*time.Hour)
	require.NoError(t, application.Execution.Housekeeping.KeepBlobTotal(t.Context()))
	kept := files()
	require.Positive(t, kept)

	endedAgo(t, application, first.ID, 25*time.Hour)
	require.NoError(t, application.Execution.Housekeeping.KeepBlobTotal(t.Context()))
	require.Zero(t, files())

	again := run()

	require.Equal(t, "2 parts green", again.Summary, "nothing from the record, and no error")
}

// A closing part is given all a part ended with or nothing, also when the record lost a file of it
// after it ended (B140).
func TestAClosingPartIsNotGivenFilesAPartDidNotEndWith(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	commit := closingProject(t, application, api.RecipePart{Name: "lint", Outputs: []string{"report/..."}}, api.RecipePart{Name: "unit"})
	id, parts := queuedSplit(t, application, commit)
	keepFile(t, application, parts[0].ID, "report/a")
	keepFile(t, application, parts[0].ID, "report/b")
	for _, part := range parts {
		finishPart(t, application, part, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	}
	_, err := application.Pool.Exec(t.Context(), "DELETE FROM run_blobs WHERE run_id = $1 AND name = 'report/b'", parts[0].ID)
	require.NoError(t, err)

	require.NoError(t, newMerger(t, application).Settle(t.Context(), id))

	run, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, "closing not run: the record holds other files of lint than it ended with", run.Summary)
	require.Len(t, partsOfRun(t, application, id), 2)
}

// A part that others need keeps its files one hour after its split run ended, another part a day,
// and neither goes while the split run is open, however long ago the part ended (B140).
func TestAPreparingPartsFilesGoAnHourAfterItsSplitRunEnded(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	outputs := []string{"cover.out"}
	commit := closingProject(t, application, api.RecipePart{Name: "build", Outputs: outputs}, api.RecipePart{Name: "unit", Outputs: outputs})
	build, unit := make(chan uuid.UUID, 1), make(chan uuid.UUID, 1)
	releaseBuild, releaseUnit := make(chan struct{}), make(chan struct{})
	application.Execution.Sandboxes.SetScript(byPart(map[string]testapplication.Script{"build": held(build, releaseBuild), "unit": held(unit, releaseUnit)}))
	id := requestRef(t, application, commit)
	preparing := testapplication.Receive(t, build, testapplication.AwaitDeadline, "the build part's start")
	keepFile(t, application, preparing, "cover.out")
	// the mark a part that others need carries from its insertion
	_, err := application.Pool.Exec(t.Context(), `UPDATE runs SET part_files = part_files || '{"prepares": true}' WHERE id = $1`, preparing)
	require.NoError(t, err)
	close(releaseBuild)
	awaitEnd(t, application, preparing)
	other := testapplication.Receive(t, unit, testapplication.AwaitDeadline, "the unit part's start")
	keepFile(t, application, other, "cover.out")
	kept := func(run uuid.UUID) (rows int) {
		require.NoError(t, application.Execution.Housekeeping.KeepBlobTotal(t.Context()))
		require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT count(*) FROM run_blobs WHERE run_id = $1", run).Scan(&rows))
		return rows
	}

	endedAgo(t, application, preparing, 2*time.Hour)
	require.Positive(t, kept(preparing), "its split run is open")

	close(releaseUnit)
	require.Equal(t, model.VerdictGreen, awaitEnd(t, application, id).Verdict)
	endedAgo(t, application, id, 59*time.Minute)
	require.Positive(t, kept(preparing))

	endedAgo(t, application, id, 61*time.Minute)
	require.Zero(t, kept(preparing))
	require.Positive(t, kept(other), "a part nothing needs keeps them a day")
}
