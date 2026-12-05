package agent_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
)

// The runner is the agent's own binary, installed read-only under its version, again at every
// start (B87).
func TestTheRunnerIsTheAgentsOwnBinary(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	path, err := agent.InstallRunner(directory, "1.2.3")
	require.NoError(t, err)
	require.Equal(t, directory+"/bin/builder-1.2.3", path)
	executable, err := os.Executable()
	require.NoError(t, err)
	installed, err := os.ReadFile(path) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	own, err := os.ReadFile(executable) //nolint:gosec // G304: the test's own binary
	require.NoError(t, err)
	require.Equal(t, own, installed)
	information, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o555), information.Mode().Perm())
	_, err = agent.InstallRunner(directory, "1.2.3")
	require.NoError(t, err, "installed again over its earlier copy")
}
