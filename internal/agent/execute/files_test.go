package execute_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
)

// A run's outcome and release are kept whole in its directory and read back (B84, B86).
func TestTheOutcomeAndTheReleaseAreKept(t *testing.T) {
	t.Parallel()
	run := uuid.New()
	directory := execute.RunDirectory(t.TempDir(), run)
	_, err := execute.ReadOutcome(directory)
	require.ErrorIs(t, err, os.ErrNotExist)

	status := 0
	outcome := protocol.Held{
		Assignment: run, Fence: 2, Outcome: &protocol.Outcome{Verdict: "red", ExitCode: &status, TimedOut: true}, Digest: "sha256:abc",
		LogBytes: 11, Stages: json.RawMessage(`{}`),
	}
	require.NoError(t, execute.WriteOutcome(directory, outcome))
	read, err := execute.ReadOutcome(directory)
	require.NoError(t, err)
	require.Equal(t, outcome, read)

	released := protocol.Released{Type: protocol.TypeReleased, Assignment: run, Fence: 2, Sandbox: uuid.NewString(), Facts: json.RawMessage(`{}`)}
	require.NoError(t, execute.WriteReleased(directory, released))
	readReleased, err := execute.ReadReleased(directory)
	require.NoError(t, err)
	require.Equal(t, released, readReleased)
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Len(t, entries, 2, "no temporary file left")
}

// A version-1 agent's kept files name the assignment "run"; a version-2 agent reads them unchanged,
// as an M3 assignment's id is its run's (B130).
func TestAVersion1AgentsKeptFilesReadUnchanged(t *testing.T) {
	t.Parallel()
	run := uuid.New()
	directory := execute.RunDirectory(t.TempDir(), run)
	require.NoError(t, os.MkdirAll(directory, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "outcome.json"),
		[]byte(`{"run":"`+run.String()+`","fence":2,"outcome":{"verdict":"green","exitCode":0,"summary":""},"logBytes":11}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "released"),
		[]byte(`{"type":"released","run":"`+run.String()+`","fence":2,"sandbox":"s"}`), 0o600))

	outcome, err := execute.ReadOutcome(directory)
	require.NoError(t, err)
	require.Equal(t, run, outcome.Assignment)
	require.Equal(t, int64(2), outcome.Fence)
	require.Equal(t, "green", outcome.Outcome.Verdict)
	released, err := execute.ReadReleased(directory)
	require.NoError(t, err)
	require.Equal(t, run, released.Assignment)
	require.Equal(t, "s", released.Sandbox)
}

// A kept file that names no assignment is an error, never the nil id a hello would be refused for
// (B86, B130).
func TestAKeptFileWithoutAnIDIsAnError(t *testing.T) {
	t.Parallel()
	directory := execute.RunDirectory(t.TempDir(), uuid.New())
	require.NoError(t, os.MkdirAll(directory, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "outcome.json"), []byte(`{"fence":2}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "released"), []byte(`{"type":"released","fence":2}`), 0o600))
	_, err := execute.ReadOutcome(directory)
	require.ErrorContains(t, err, "names no assignment")
	_, err = execute.ReadReleased(directory)
	require.ErrorContains(t, err, "names no assignment")
}

// A version-2 agent's kept files of an M3 assignment name it "run" as well, so a version-1 agent
// reads them after a downgrade (B130).
func TestAVersion2AgentsKeptFilesReadAsVersion1(t *testing.T) {
	t.Parallel()
	run := uuid.New()
	directory := execute.RunDirectory(t.TempDir(), run)
	require.NoError(t, execute.WriteOutcome(directory, protocol.Held{Assignment: run, Fence: 3, Outcome: &protocol.Outcome{Verdict: "green"}}))
	require.NoError(t, execute.WriteReleased(directory, protocol.Released{Type: protocol.TypeReleased, Assignment: run, Fence: 3, Sandbox: "s"}))
	for _, name := range []string{"outcome.json", "released"} {
		data, err := os.ReadFile(filepath.Join(directory, name)) //nolint:gosec // G304: the test's own directory
		require.NoError(t, err)
		var version1 struct { // the fields version 1 reads and checks
			Run   uuid.UUID `json:"run"`
			Fence int64     `json:"fence"`
		}
		require.NoError(t, json.Unmarshal(data, &version1), name)
		require.Equal(t, run, version1.Run, name)
		require.Equal(t, int64(3), version1.Fence, name)
	}
	outcome, err := execute.ReadOutcome(directory)
	require.NoError(t, err)
	require.Equal(t, run, outcome.Assignment, "and version 2 reads them as before")
}

// A run's file syncs its directory, then every ancestor up to the data directory, at every write;
// a failed sync is the write's error, and the next write syncs the whole path again, also where
// the directories existed already (B86). Not parallel: it replaces the package's sync.
func TestARunsWholePathIsSyncedAtEveryWrite(t *testing.T) { //nolint:paralleltest // replaces a package variable
	data := t.TempDir()
	var synced []string
	failOnce := ""
	original := *execute.SyncDirectory
	t.Cleanup(func() { *execute.SyncDirectory = original })
	*execute.SyncDirectory = func(directory string) error {
		synced = append(synced, directory)
		if directory == failOnce {
			failOnce = ""
			return errors.New("the disk failed")
		}
		return original(directory)
	}
	agentDirectory := filepath.Join(data, "agent")
	run := uuid.New()
	directory := execute.RunDirectory(agentDirectory, run)
	path := []string{directory, filepath.Join(agentDirectory, "runs"), agentDirectory, data}

	failOnce = agentDirectory
	require.ErrorContains(t, execute.WriteOutcome(directory, protocol.Held{Assignment: run, Fence: 1}), "the disk failed")
	synced = nil
	require.NoError(t, execute.WriteOutcome(directory, protocol.Held{Assignment: run, Fence: 1}), "the retry")
	require.Equal(t, path, synced, "the retry syncs every ancestor again, not only the run's directory")

	synced = nil
	require.NoError(t, execute.WriteReleased(directory, protocol.Released{Assignment: run, Fence: 1}))
	require.Equal(t, path, synced, "and so does every later write")
}

// A run's directory removed between its creation and the file's (the older fence's last file and
// its empty directory going) is made again: the newer fence's outcome is kept (B89). Not parallel:
// it sets a package seam.
func TestAKeptFileIsWrittenWhenItsDirectoryWentInBetween(t *testing.T) { //nolint:paralleltest // sets a package variable
	directory := execute.RunDirectory(t.TempDir(), uuid.New())
	removals := 0
	*execute.DirectoryMade = func() {
		if removals < 2 {
			removals++
			require.NoError(t, os.Remove(directory))
		}
	}
	t.Cleanup(func() { *execute.DirectoryMade = nil })
	require.NoError(t, execute.WriteOutcome(directory, protocol.Held{Assignment: uuid.New(), Fence: 2}))
	require.Equal(t, 2, removals)
	read, err := execute.ReadOutcome(directory)
	require.NoError(t, err)
	require.Equal(t, int64(2), read.Fence)
}

// The run's directory removed by the remover of another of its files, between this one's sync of
// it and its own removal, is no error; any other failure to remove it stays one. Not parallel: it
// replaces the sync.
func TestADirectoryAnotherRemoverTookIsNoError(t *testing.T) {
	original := *execute.SyncDirectory
	t.Cleanup(func() { *execute.SyncDirectory = original })
	data := t.TempDir()
	directory := execute.RunDirectory(data, uuid.New())
	require.NoError(t, execute.WriteOutcome(directory, protocol.Held{Assignment: uuid.New(), Fence: 1}))
	*execute.SyncDirectory = func(synced string) error {
		err := original(synced)
		if synced == directory {
			require.NoError(t, os.Remove(directory))
		}
		return err
	}
	require.NoError(t, execute.RemoveOutcome(directory))

	if os.Geteuid() == 0 {
		return // no permission stops root
	}
	*execute.SyncDirectory = original
	require.NoError(t, execute.WriteOutcome(directory, protocol.Held{Assignment: uuid.New(), Fence: 1}))
	runs := filepath.Dir(directory)
	require.NoError(t, os.Chmod(runs, 0o500))                       //nolint:gosec // G302: a directory
	t.Cleanup(func() { require.NoError(t, os.Chmod(runs, 0o700)) }) //nolint:gosec // G302: a directory
	require.ErrorIs(t, execute.RemoveOutcome(directory), os.ErrPermission)
}
