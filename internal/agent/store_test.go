package agent_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
)

// The file store keeps one outcome and one release per run across a restart, removes only the
// fence it is asked for, and the run's directory with its last file (B84, B86).
func TestTheFileStoreKeepsWhatARestartNeeds(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	store := agent.NewFileStore(directory, newEvents().emitter())
	run := uuid.New()
	outcome := protocol.Held{Assignment: run, Fence: 2, Outcome: &protocol.Outcome{Verdict: "green"}, LogBytes: 7, Stages: json.RawMessage(`{"command":5}`)}
	require.NoError(t, store.WriteOutcome(outcome))
	require.NoError(t, store.WriteReleased(protocol.Released{Type: protocol.TypeReleased, Assignment: run, Fence: 2, Sandbox: "s"}))

	again := agent.NewFileStore(directory, newEvents().emitter())
	outcomes, err := again.Outcomes()
	require.NoError(t, err)
	require.Equal(t, []protocol.Held{outcome}, outcomes)
	releases, err := again.Releases()
	require.NoError(t, err)
	require.Len(t, releases, 1)

	require.NoError(t, again.RemoveOutcome(runs.Pair{Assignment: run, Fence: 1}), "another fence's: nothing")
	outcomes, err = again.Outcomes()
	require.NoError(t, err)
	require.Len(t, outcomes, 1)
	require.NoError(t, again.RemoveOutcome(runs.Pair{Assignment: run, Fence: 2}))
	require.NoError(t, again.RemoveReleased(runs.Pair{Assignment: run, Fence: 2}))
	require.NoError(t, again.RemoveReleased(runs.Pair{Assignment: run, Fence: 2}), "none left: no error")
	_, err = os.Stat(execute.RunDirectory(directory, run))
	require.ErrorIs(t, err, os.ErrNotExist, "the run's directory goes with its last file")
}

// An assignment's results are kept beside its outcome across a restart and go with it, before it
// (B123).
func TestTheFileStoreKeepsUnitResultsWithTheirOutcome(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	store := agent.NewFileStore(directory, newEvents().emitter())
	run := uuid.New()
	results, reference, err := protocol.NewUnitResults(run, 2, json.RawMessage(`{"units":["a"]}`))
	require.NoError(t, err)
	require.NoError(t, store.WriteUnitResults(results))
	require.NoError(t, store.WriteOutcome(protocol.Held{Assignment: run, Fence: 2, Outcome: &protocol.Outcome{Verdict: "green"}, UnitResults: &reference}))

	again := agent.NewFileStore(directory, newEvents().emitter())
	read, err := again.UnitResults(runs.Pair{Assignment: run, Fence: 2})
	require.NoError(t, err)
	require.Equal(t, results, read)
	require.Equal(t, reference, protocol.ReferenceOf(read.Results))
	require.NoError(t, again.RemoveOutcome(runs.Pair{Assignment: run, Fence: 1}), "another fence's: nothing")
	_, err = again.UnitResults(runs.Pair{Assignment: run, Fence: 2})
	require.NoError(t, err, "kept while its outcome is another fence's")
	require.NoError(t, again.RemoveOutcome(runs.Pair{Assignment: run, Fence: 2}))
	_, err = again.UnitResults(runs.Pair{Assignment: run, Fence: 2})
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(execute.RunDirectory(directory, run))
	require.ErrorIs(t, err, os.ErrNotExist, "nothing keeps the directory")
}

// A late removal of an older fence's outcome takes neither the next fence's outcome nor its
// results, written before or after it: each file goes by its own fence (B123).
func TestALateRemovalOfAnOlderFenceKeepsTheNextFencesResults(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	store := agent.NewFileStore(directory, newEvents().emitter())
	run := uuid.New()
	write := func(fence int64, outcome bool) {
		results, reference, err := protocol.NewUnitResults(run, fence, json.RawMessage(`{"fence":`+strconv.FormatInt(fence, 10)+`}`))
		require.NoError(t, err)
		require.NoError(t, store.WriteUnitResults(results))
		if outcome {
			require.NoError(t, store.WriteOutcome(protocol.Held{Assignment: run, Fence: fence, Outcome: &protocol.Outcome{Verdict: "green"}, UnitResults: &reference}))
		}
	}
	write(1, true)
	write(2, false)                                                               // the next fence's results, its outcome not yet
	require.NoError(t, store.RemoveOutcome(runs.Pair{Assignment: run, Fence: 1})) // the older fence's removal, late
	write(2, true)

	results, err := store.UnitResults(runs.Pair{Assignment: run, Fence: 2})
	require.NoError(t, err, "the next fence's results stay")
	require.Equal(t, int64(2), results.Fence)
	outcomes, err := store.Outcomes()
	require.NoError(t, err)
	require.Len(t, outcomes, 1)
	require.Equal(t, int64(2), outcomes[0].Fence)

	require.NoError(t, store.RemoveOutcome(runs.Pair{Assignment: run, Fence: 1}), "once more, with the next fence's outcome written")
	_, err = store.UnitResults(runs.Pair{Assignment: run, Fence: 2})
	require.NoError(t, err)
}

// Results that cannot be read to verify their fence (JSON of another shape) stop the outcome's
// removal: both stay and the removal is tried again, as an unreadable outcome does (B123).
func TestUnreadableResultsKeepTheirOutcome(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	store := agent.NewFileStore(directory, newEvents().emitter())
	run := uuid.New()
	require.NoError(t, store.WriteOutcome(protocol.Held{Assignment: run, Fence: 1, Outcome: &protocol.Outcome{Verdict: "green"}}))
	results := filepath.Join(execute.RunDirectory(directory, run), "units.json")
	require.NoError(t, os.WriteFile(results, []byte(`{"assignment":"`+run.String()+`","fence":"one"}`), 0o600))

	require.Error(t, store.RemoveOutcome(runs.Pair{Assignment: run, Fence: 1}))
	outcomes, err := store.Outcomes()
	require.NoError(t, err)
	require.Len(t, outcomes, 1, "the outcome stays with results whose fence cannot be read")
	require.FileExists(t, results)
}

// A damaged file is said on a wide event and left out: one run does not keep the agent from
// starting.
func TestADamagedOutcomeIsLeftOut(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	events := newEvents()
	store := agent.NewFileStore(directory, events.emitter())
	healthy, damaged := uuid.New(), uuid.New()
	require.NoError(t, store.WriteOutcome(protocol.Held{Assignment: healthy, Fence: 1, Outcome: &protocol.Outcome{Verdict: "red"}}))
	require.NoError(t, os.MkdirAll(execute.RunDirectory(directory, damaged), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(execute.RunDirectory(directory, damaged), "outcome.json"), []byte("{"), 0o600))
	outcomes, err := store.Outcomes()
	require.NoError(t, err)
	require.Len(t, outcomes, 1)
	require.Equal(t, healthy, outcomes[0].Assignment)
	said := events.await(t, "agent.store.outcome")
	require.Equal(t, true, said["degraded"])
}

// A file whose fence cannot be read stays: a removal of another fence never deletes it (B86).
func TestAnUnreadableFileIsNotRemovedBlind(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads every file")
	}
	directory := t.TempDir()
	store := agent.NewFileStore(directory, newEvents().emitter())
	run := uuid.New()
	require.NoError(t, store.WriteOutcome(protocol.Held{Assignment: run, Fence: 2, Outcome: &protocol.Outcome{Verdict: "green"}}))
	file := filepath.Join(execute.RunDirectory(directory, run), "outcome.json")
	require.NoError(t, os.Chmod(file, 0))
	t.Cleanup(func() { _ = os.Chmod(file, 0o600) })
	require.Error(t, store.RemoveOutcome(runs.Pair{Assignment: run, Fence: 1}))
	require.FileExists(t, file)
}

// A removal whose file is already gone finishes its directory's removal: the retry after a failed
// sync leaves no empty run directory.
func TestARemovalAfterAFailedSyncFinishesTheDirectory(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	store := agent.NewFileStore(directory, newEvents().emitter())
	run := uuid.New()
	require.NoError(t, os.MkdirAll(execute.RunDirectory(directory, run), 0o750)) // its file removed, the directory left
	require.NoError(t, store.RemoveOutcome(runs.Pair{Assignment: run, Fence: 1}))
	_, err := os.Stat(execute.RunDirectory(directory, run))
	require.ErrorIs(t, err, os.ErrNotExist)
}

// A file of valid JSON whose field has the wrong type may be another fence's: neither removal
// deletes it, both answer the decoding error; a file that is not JSON at all goes (B86).
func TestOnlyAFileThatIsNotJSONGoesBlind(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"outcome.json", "released"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := t.TempDir()
			store := agent.NewFileStore(directory, newEvents().emitter())
			remove := store.RemoveOutcome
			if name == "released" {
				remove = store.RemoveReleased
			}
			run := uuid.New()
			file := filepath.Join(execute.RunDirectory(directory, run), name)
			require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
			require.NoError(t, os.WriteFile(file, []byte(`{"assignment":"`+run.String()+`","fence":"two"}`), 0o600))
			require.Error(t, remove(runs.Pair{Assignment: run, Fence: 1}), "its fence cannot be verified")
			require.FileExists(t, file)
			require.NoError(t, os.WriteFile(file, []byte("{"), 0o600))
			require.NoError(t, remove(runs.Pair{Assignment: run, Fence: 1}))
			require.NoFileExists(t, file)
		})
	}
}
