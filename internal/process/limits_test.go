package process_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/process"
)

func TestWrapRunsTheProgramThroughLimitExec(t *testing.T) {
	limits := process.Limits{FileBytes: 1 << 20, CPU: 90 * time.Second, AddressBytes: 1 << 30, Descriptors: 64}

	wrapped := limits.Wrap("/server", process.Invocation{Program: "git", Arguments: []string{"fetch", "x"}, Directory: "/d"})

	require.Equal(t, "/server", wrapped.Program)
	require.Equal(t, []string{"limit-exec", "1048576", "90", "1073741824", "64", "git", "fetch", "x"}, wrapped.Arguments)
	require.Equal(t, "/d", wrapped.Directory)
	parsed, command, err := process.ParseLimitExec(wrapped.Arguments[1:])
	require.NoError(t, err)
	require.Equal(t, limits, parsed)
	require.Equal(t, []string{"git", "fetch", "x"}, command)
}

func TestParseLimitExecRefusesABadCommandLine(t *testing.T) {
	_, _, err := process.ParseLimitExec([]string{"1", "2", "3", "4"})
	require.Error(t, err)
	_, _, err = process.ParseLimitExec([]string{"1", "x", "3", "4", "git"})
	require.Error(t, err)
	_, _, err = process.ParseLimitExec([]string{"1", "0", "3", "4", "git"})
	require.Error(t, err)
}

func TestLimitExecMainTakesOnlyItsOwnCommandLines(t *testing.T) {
	t.Parallel()
	var stderr strings.Builder

	status, handled := process.LimitExecMain([]string{"server", process.LimitExecCommand, "1"}, &stderr)

	require.True(t, handled)
	require.Equal(t, 2, status)
	require.Contains(t, stderr.String(), "usage")
	for _, arguments := range [][]string{{"server"}, {"server", "probe"}} {
		_, handled := process.LimitExecMain(arguments, &stderr)
		require.False(t, handled, arguments)
	}
}
