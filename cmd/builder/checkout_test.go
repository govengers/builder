package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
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

// A run on an agent that no welcome named the bounds of a workspace to ends errored at its
// checkout (B82, B92), and its sandbox is released (B88, B90).
func TestARunBeforeTheWorkspaceBoundsEndsErroredAtItsCheckout(t *testing.T) {
	t.Parallel()
	data, err := os.MkdirTemp("/tmp", "builder-") // short: a sandbox's runner socket lives below it
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	store, err := hostshare.New(&hostshare.Options{DataDirectory: data, Home: t.TempDir(), Registerer: prometheus.NewRegistry()})
	require.NoError(t, err)
	workspaces, err := checkout.New(&checkout.Options{Store: store, Home: t.TempDir(), Bounds: &checkout.Bounds{}})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"), Runtime: runtimeBeforeTheContainer{},
		Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: workspaces,
	})
	require.NoError(t, err)
	executions := agent.ExecutionsOf(executor, runtimeBeforeTheContainer{}, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, "example.com/agent:1")
	execution := executions.Execute(t.Context(), protocol.Assign{
		Type: protocol.TypeAssign, Run: uuid.New(), Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Command: []string{"true"}, Timeout: 60,
	}, func(time.Time) {})
	require.Equal(t, "errored", execution.Outcome.Verdict)
	require.Equal(t, "the sandbox could not be prepared: the leader named no workspace bounds; upgrade the server before its agents", execution.Outcome.Summary)
	release, err := execution.Release(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, release.Sandbox)
}

// removalsThatWait is a runtime whose network removals wait for their context, and record the
// ones that ended.
type removalsThatWait struct {
	runtimeBeforeTheContainer
	removed chan string
}

func (r removalsThatWait) RemoveNetwork(ctx context.Context, name string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(100 * time.Millisecond): // a slow removal that ends
		r.removed <- name
		return nil
	}
}

// refusedCheckout is a checkout that writes nothing and refuses.
func refusedCheckout(context.Context, execute.Assignment, string) error {
	return &execute.SummaryError{Summary: "the tree cannot be written", Err: errors.New("refused")}
}

// executedUntilItsCheckout is one run on an agent whose shutdown context is shutdown, ended by a
// refused checkout with its sandbox's network made: its execution, to release.
func executedUntilItsCheckout(shutdown context.Context, t *testing.T, runtime execute.Runtime) runs.Execution {
	t.Helper()
	data, err := os.MkdirTemp("/tmp", "builder-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(data) })
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"), Runtime: runtime,
		Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: refusedCheckout, Shutdown: shutdown,
	})
	require.NoError(t, err)
	return agent.ExecutionsOf(executor, runtime, protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, "example.com/agent:1").Execute(
		t.Context(), protocol.Assign{Type: protocol.TypeAssign, Run: uuid.New(), Fence: 1, Project: uuid.New(), Image: "example.com/sandbox:1", Timeout: 60},
		func(time.Time) {})
}

// A sandbox's removal runs on the agent's shutdown context, through the adapter and the executor:
// a cancelled caller (a run settled, the self-fence) does not cut it, and the release answers
// only once it is done; the agent's shutdown ends it within its bound, what is left stays for
// the next start (B86).
func TestARemovalEndsWithTheShutdownAlone(t *testing.T) {
	t.Parallel()
	t.Run("a cancelled caller", func(t *testing.T) {
		t.Parallel()
		runtime := removalsThatWait{removed: make(chan string, 4)}
		execution := executedUntilItsCheckout(t.Context(), t, runtime)
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := execution.Release(cancelled)
		require.NoError(t, err, "the removal went on and ended")
		require.Len(t, runtime.removed, 1)
	})
	t.Run("the shutdown", func(t *testing.T) {
		t.Parallel()
		runtime := removalsThatWait{removed: make(chan string, 4)}
		shutdown, shut := context.WithCancel(t.Context())
		execution := executedUntilItsCheckout(shutdown, t, runtime)
		shut()
		began := time.Now()
		_, err := execution.Release(t.Context())
		require.Error(t, err, "the network is left for the next start")
		require.Less(t, time.Since(began), 2*time.Second, "the release kept the shutdown's bound")
		require.Empty(t, runtime.removed)
	})
}
