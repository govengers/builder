package testdatabase

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A failed stop reports the server's own log, the first stop a test makes included: here a second
// stop fails (nothing runs), and its report carries the shutdown the test's first stop logged.
func TestAFailedStopReportsTheServersLogOfTheFirstStop(t *testing.T) {
	t.Parallel()
	database := NewRestartable(t)
	database.Stop(t)
	err := database.pgctl(t.Context(), 10*time.Second, "stop", "-m", "fast")
	require.Error(t, err)
	require.ErrorContains(t, err, "the server's log:")
	require.ErrorContains(t, err, "database system is shut down", "the shutdown of the test's first stop is in the log")
}
