package repository_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// A run's file is read, as it is written, only for an assignment that still runs as that agent's
// with that fence, of a run that still runs: what the record says ends a read at once, before the
// leader has acted on a cancellation (B144).
func TestAFileIsReadOnlyForARunningAssignment(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run, assignment := unitAssigned(t, repositories, pool, agent)
	hash := strings.Repeat("a", 64)
	_, err := pool.Exec(t.Context(), "INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient) VALUES ($1, 'out', $2, 7, false, false)", run.ID, hash)
	require.NoError(t, err)
	reader := model.BlobWriter{Assignment: assignment, Agent: agent, Fence: 1}

	size, err := repositories.RunBlobs.Size(t.Context(), run.ID, hash, reader)
	require.NoError(t, err)
	require.Equal(t, int64(7), size)

	for name, other := range map[string]model.BlobWriter{
		"another agent": {Assignment: assignment, Agent: agentKey(t, repositories), Fence: 1},
		"another fence": {Assignment: assignment, Agent: agent, Fence: 2},
	} {
		_, err := repositories.RunBlobs.Size(t.Context(), run.ID, hash, other)
		require.ErrorIs(t, err, model.ErrNotFound, name)
	}
	for _, ended := range []struct{ name, change, back string }{
		{
			"a cancelled run", "UPDATE runs SET state = 'cancelled', cancelled_at = now() WHERE id = $1",
			"UPDATE runs SET state = 'running', cancelled_at = NULL WHERE id = $1",
		},
		{
			"an assignment given up", "UPDATE assignments SET state = 'given_up', ended_at = now() WHERE run_id = $1",
			"UPDATE assignments SET state = 'assigned', ended_at = NULL WHERE run_id = $1",
		},
	} {
		_, err := pool.Exec(t.Context(), ended.change, run.ID)
		require.NoError(t, err, ended.name)
		_, err = repositories.RunBlobs.Size(t.Context(), run.ID, hash, reader)
		require.ErrorIs(t, err, model.ErrNotFound, ended.name)
		_, err = pool.Exec(t.Context(), ended.back, run.ID)
		require.NoError(t, err, ended.name)
	}
}
