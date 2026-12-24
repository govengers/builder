package replica_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A polled condition reads a side's files while the follower removes some of them.
func TestAFileRemovedSinceItWasListedIsNotInTheContents(t *testing.T) {
	t.Parallel()
	side := newSide(t)
	removed, stays := logName(), logName()
	side.write(t, removed, "gone")
	side.write(t, stays, "stays")
	listed, err := side.files.List()
	require.NoError(t, err)
	require.Len(t, listed, 2)
	require.NoError(t, os.Remove(filepath.Join(side.directory, filepath.FromSlash(removed))))

	require.Equal(t, map[string]string{stays: "stays"}, side.read(t, listed))
}
