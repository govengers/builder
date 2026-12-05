package agent_test

import (
	"encoding/json"
	"os"
	"path/filepath"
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
	outcome := protocol.Held{Run: run, Fence: 2, Outcome: &protocol.Outcome{Verdict: "green"}, LogBytes: 7, Stages: json.RawMessage(`{"command":5}`)}
	require.NoError(t, store.WriteOutcome(outcome))
	require.NoError(t, store.WriteReleased(protocol.Released{Type: protocol.TypeReleased, Run: run, Fence: 2, Sandbox: "s"}))

	again := agent.NewFileStore(directory, newEvents().emitter())
	outcomes, err := again.Outcomes()
	require.NoError(t, err)
	require.Equal(t, []protocol.Held{outcome}, outcomes)
	releases, err := again.Releases()
	require.NoError(t, err)
	require.Len(t, releases, 1)

	require.NoError(t, again.RemoveOutcome(runs.Pair{Run: run, Fence: 1}), "another fence's: nothing")
	outcomes, err = again.Outcomes()
	require.NoError(t, err)
	require.Len(t, outcomes, 1)
	require.NoError(t, again.RemoveOutcome(runs.Pair{Run: run, Fence: 2}))
	require.NoError(t, again.RemoveReleased(runs.Pair{Run: run, Fence: 2}))
	require.NoError(t, again.RemoveReleased(runs.Pair{Run: run, Fence: 2}), "none left: no error")
	_, err = os.Stat(execute.RunDirectory(directory, run))
	require.ErrorIs(t, err, os.ErrNotExist, "the run's directory goes with its last file")
}

// A damaged file is said on a wide event and left out: one run does not keep the agent from
// starting.
func TestADamagedOutcomeIsLeftOut(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	events := newEvents()
	store := agent.NewFileStore(directory, events.emitter())
	healthy, damaged := uuid.New(), uuid.New()
	require.NoError(t, store.WriteOutcome(protocol.Held{Run: healthy, Fence: 1, Outcome: &protocol.Outcome{Verdict: "red"}}))
	require.NoError(t, os.MkdirAll(execute.RunDirectory(directory, damaged), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(execute.RunDirectory(directory, damaged), "outcome.json"), []byte("{"), 0o600))
	outcomes, err := store.Outcomes()
	require.NoError(t, err)
	require.Len(t, outcomes, 1)
	require.Equal(t, healthy, outcomes[0].Run)
	said := events.await(t, "agent.store.outcome")
	require.Equal(t, true, said["degraded"])
}
