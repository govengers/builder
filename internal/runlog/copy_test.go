package runlog_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/runlog"
)

// A copy takes the original's bytes only at its end: what it has is skipped, a gap is refused,
// nothing goes past a log's bound, and its followers end once it closes (B71, B89).
func TestACopyTakesTheOriginalAtItsEnd(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 8, 4)
	run := uuid.New()
	copier, err := logs.Copy(run, 1)
	require.NoError(t, err)
	_, err = logs.Create(run)
	require.ErrorIs(t, err, runlog.ErrWriting, "one writer")
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()

	size, err := copier.Append(0, []byte("abc"))
	require.NoError(t, err)
	require.Equal(t, int64(3), size)
	size, err = copier.Append(5, []byte("x"))
	require.ErrorIs(t, err, runlog.ErrGap)
	require.Equal(t, int64(3), size)
	size, err = copier.Append(1, []byte("bcdef"))
	require.NoError(t, err, "the overlap is skipped")
	require.Equal(t, int64(6), size)
	size, err = copier.Append(6, make([]byte, 8192))
	require.NoError(t, err)
	require.Equal(t, int64(8+4+4096), size, "the bound and its cut line, no more")

	logs.End(run)
	require.NoError(t, copier.Close())
	require.Len(t, readAll(t, follower, 0), 8+4+4096)
}

// The leader's copy holds what the agent's file holds at most: one bound for both (B71, B89).
func TestTheCopysBoundIsTheAgentsBound(t *testing.T) {
	t.Parallel()
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	require.Equal(t, int64(protocol.MaximumLogBytes), logs.CopyBound())
}
