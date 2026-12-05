package main

import (
	"context"
	"encoding/json"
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

// objectsAtHand is an object store that has every run's objects already.
type objectsAtHand struct{}

func (objectsAtHand) Fetch(context.Context, uuid.UUID, string, ...string) (string, error) {
	return "/nowhere", nil
}

func (objectsAtHand) Unpin(context.Context, uuid.UUID, string) error { return nil }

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
	executions := agent.ExecutionsOf(executor, objectsAtHand{}, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64})
	execution := executions.Execute(t.Context(), protocol.Assign{
		Type: protocol.TypeAssign, Run: uuid.New(), Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Command: []string{"true"}, Timeout: 60,
	}, func(time.Time) {})
	require.Equal(t, "errored", execution.Outcome.Verdict)
	require.Equal(t, summaryNoWorkspaceCheckoutYet, execution.Outcome.Summary)
	var stages map[string]int64
	require.NoError(t, json.Unmarshal(execution.Stages, &stages))
	require.Contains(t, stages, "fetch", "the objects were fetched before the claim")
	release, err := execution.Release(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, release.Sandbox)
}
