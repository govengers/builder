package agent_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/runlog"
)

// The agent's background work tries a sandbox directory that could not be removed again (B86).
func TestTheAgentsBackgroundRemovesWhatCouldNotBeRemovedBefore(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root removes from a directory without permission")
	}
	data := t.TempDir()
	sandboxes := filepath.Join(data, "agent", "sandboxes")
	left := filepath.Join(sandboxes, "s1")
	require.NoError(t, os.MkdirAll(left, 0o750))
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeWithNothingLeft{}, Cgroups: execute.Cgroups{Root: t.TempDir()}, Logs: logs,
		Checkout: func(context.Context, execute.Assignment, string) error { return errNever },
	})
	require.NoError(t, err)
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: runtimeWithNothingLeft{}, UnremovableInterval: 10 * time.Millisecond})
	require.NoError(t, os.Chmod(sandboxes, 0o500))       //nolint:gosec // G302: the directory's entry cannot be removed
	t.Cleanup(func() { _ = os.Chmod(sandboxes, 0o700) }) //nolint:gosec // G302: the test's cleanup removes it
	require.NoError(t, executions.RemoveLeftovers(t.Context()))
	require.Equal(t, 1, executor.Unremovable())

	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- executions.Background(ctx) }()
	require.NoError(t, os.Chmod(sandboxes, 0o700)) //nolint:gosec // G302: as root's deletion would, it can go now

	require.Eventually(t, func() bool { return executor.Unremovable() == 0 }, 10*time.Second, 10*time.Millisecond)
	require.NoDirExists(t, left)
	cancel()
	require.ErrorIs(t, <-ended, context.Canceled)
}
