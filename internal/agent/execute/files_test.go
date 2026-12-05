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
	outcome := execute.Outcome{
		Run: run, Fence: 2, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &status}, Digest: "sha256:" + string(make([]byte, 0)),
		LogBytes: 11, Stages: json.RawMessage(`{}`),
	}
	require.NoError(t, execute.WriteOutcome(directory, outcome))
	read, err := execute.ReadOutcome(directory)
	require.NoError(t, err)
	require.Equal(t, outcome, read)

	released := execute.Released{Run: run, Fence: 2, Sandbox: uuid.New(), Facts: json.RawMessage(`{}`)}
	require.NoError(t, execute.WriteReleased(directory, released))
	readReleased, err := execute.ReadReleased(directory)
	require.NoError(t, err)
	require.Equal(t, released, readReleased)
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	require.Len(t, entries, 2, "no temporary file left")
}

// A run's file syncs the parent of every directory its write created, deepest first, then the
// run's directory after the rename; a failed sync is the write's error (B86). Not parallel: it
// replaces the package's sync.
func TestTheRunsDirectoriesAreSyncedUpToTheFirstThatExisted(t *testing.T) { //nolint:paralleltest // replaces a package variable
	root := t.TempDir()
	var synced []string
	original := *execute.SyncDirectory
	t.Cleanup(func() { *execute.SyncDirectory = original })
	*execute.SyncDirectory = func(directory string) error {
		synced = append(synced, directory)
		return original(directory)
	}
	agentDirectory := filepath.Join(root, "agent")
	run := uuid.New()
	directory := execute.RunDirectory(agentDirectory, run)
	require.NoError(t, execute.WriteOutcome(directory, execute.Outcome{Run: run, Fence: 1}))
	require.Equal(t, []string{filepath.Join(agentDirectory, "runs"), agentDirectory, root, directory}, synced)

	failing := errors.New("the disk failed")
	*execute.SyncDirectory = func(directory string) error {
		if directory == filepath.Join(agentDirectory, "runs") {
			return failing
		}
		return nil
	}
	require.ErrorIs(t, execute.WriteOutcome(execute.RunDirectory(agentDirectory, uuid.New()), execute.Outcome{Fence: 1}), failing)
}
