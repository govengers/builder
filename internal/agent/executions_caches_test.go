package agent_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/runlog"
)

// runtimeWithNothingLeft is a runtime in which no earlier process left anything.
type runtimeWithNothingLeft struct{ runtimeNever }

func (runtimeWithNothingLeft) ListOwnContainers(context.Context) ([]containers.ContainerSummary, error) {
	return nil, nil
}

func (runtimeWithNothingLeft) ListOwnNetworks(context.Context) ([]containers.NetworkSummary, error) {
	return nil, nil
}

// An agent restarted while the caches an earlier process set aside are being removed offers its
// places at once: the start's removal of leftovers does not take them, the task behind the start
// does (B177).
func TestTheStartDoesNotWaitForTheRemovalOfSetAsideCaches(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	aside := filepath.Join(data, "cache", ".removing-earlier")
	require.NoError(t, os.MkdirAll(aside, 0o750))
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeWithNothingLeft{}, Cgroups: execute.Cgroups{Root: t.TempDir()}, Logs: logs,
		Checkout: func(context.Context, execute.Assignment, string) error { return errNever },
	})
	require.NoError(t, err)
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{Executor: executor, Runtime: runtimeWithNothingLeft{}})

	require.NoError(t, executions.RemoveLeftovers(t.Context()))

	require.DirExists(t, aside)
	require.NoError(t, executions.RemoveSetAsideCaches(t.Context()))
	require.NoDirExists(t, aside)
}
