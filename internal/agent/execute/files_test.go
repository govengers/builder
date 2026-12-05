package execute_test

import (
	"encoding/json"
	"os"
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
