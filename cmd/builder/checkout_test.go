package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/runlog"
)

// runtimeBeforeTheContainer is a runtime whose image and network exist: a run gets as far as its
// workspace's checkout and no further.
type runtimeBeforeTheContainer struct{}

func (runtimeBeforeTheContainer) Digest(context.Context, string) (string, error) {
	return "sha256:0000000000000000000000000000000000000000000000000000000000000000", nil
}

func (runtimeBeforeTheContainer) CreateNetwork(context.Context, string, map[string]string) error {
	return nil
}

func (runtimeBeforeTheContainer) RemoveNetwork(context.Context, string) error { return nil }

func (runtimeBeforeTheContainer) CreateContainer(context.Context, engine.ContainerSpec) (string, error) {
	panic("no container before a checkout")
}
func (runtimeBeforeTheContainer) StartContainer(context.Context, string) error  { return nil }
func (runtimeBeforeTheContainer) KillContainer(context.Context, string) error   { return nil }
func (runtimeBeforeTheContainer) RemoveContainer(context.Context, string) error { return nil }
func (runtimeBeforeTheContainer) InspectContainer(context.Context, string) (engine.ContainerState, error) {
	return engine.ContainerState{}, engine.ErrNotFound
}

func (runtimeBeforeTheContainer) ListOwnContainers(context.Context) ([]engine.ContainerSummary, error) {
	return nil, nil
}

func (runtimeBeforeTheContainer) ListOwnNetworks(context.Context) ([]engine.NetworkSummary, error) {
	return nil, nil
}

func (runtimeBeforeTheContainer) CgroupDriver(context.Context) (string, string, error) {
	return "systemd", "2", nil
}

// Until W9a A3, every run on an agent ends errored with the placeholder checkout's summary, and
// its sandbox is released (B88, B90).
func TestARunOnAnAgentEndsErroredUntilTheWorkspaceCheckout(t *testing.T) {
	t.Parallel()
	data, err := os.MkdirTemp("/tmp", "builder-") // short: a sandbox's runner socket lives below it
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"), Runtime: runtimeBeforeTheContainer{},
		Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: noWorkspaceCheckoutYet,
	})
	require.NoError(t, err)
	executions := agent.ExecutionsOf(executor, runtimeBeforeTheContainer{}, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, "example.com/agent:1")
	execution := executions.Execute(t.Context(), protocol.Assign{
		Type: protocol.TypeAssign, Run: uuid.New(), Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Command: []string{"true"}, Timeout: 60,
	}, func(time.Time) {})
	require.Equal(t, "errored", execution.Outcome.Verdict)
	require.Equal(t, summaryNoWorkspaceCheckoutYet, execution.Outcome.Summary)
	release, err := execution.Release(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, release.Sandbox)
}

// removalsThatWait is a runtime whose network removals wait for their context.
type removalsThatWait struct{ runtimeBeforeTheContainer }

func (removalsThatWait) RemoveNetwork(ctx context.Context, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}

// A sandbox's release ends with its context, through the adapter and the executor: a stopping
// agent's removals keep its stop's bound, and what is left stays for a later release (B86).
func TestAReleaseEndsWithItsContext(t *testing.T) {
	t.Parallel()
	data, err := os.MkdirTemp("/tmp", "builder-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	runtime := removalsThatWait{}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"), Runtime: runtime,
		Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: noWorkspaceCheckoutYet,
	})
	require.NoError(t, err)
	execution := agent.ExecutionsOf(executor, runtime, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, "example.com/agent:1").Execute(
		t.Context(), protocol.Assign{Type: protocol.TypeAssign, Run: uuid.New(), Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Timeout: 60},
		func(time.Time) {})
	bounded, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	_, err = execution.Release(bounded)
	require.Error(t, err, "the network is still there")
	require.Less(t, time.Since(began), 2*time.Second, "the release kept its context's bound")
}
