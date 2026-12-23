package execute_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
)

// proves runs the start check against a fake runtime shaped first.
func proves(t *testing.T, shape func(*fakeRuntime)) (*fakeRuntime, string, error) {
	t.Helper()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	shape(runtime)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: filepath.Join(data, "agent", "bin", "builder-1"), Runtime: runtime,
		Cgroups: runtime.cgroups, Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	return runtime, data, executor.Prove(t.Context(), "example.com/agent:1", "sha256:agent", execute.Limits{})
}

// A probe container of the agent's own image whose cgroup is where the agent reads proves the
// path; the probe leaves nothing behind (B88).
func TestTheStartCheckProvesTheCgroupPath(t *testing.T) {
	t.Parallel()
	runtime, data, err := proves(t, func(*fakeRuntime) {})
	require.NoError(t, err)
	spec := runtime.specs[0]
	require.Equal(t, "sha256:agent", spec.Image, "the agent's image by its id")
	require.Equal(t, "example.com/agent:1", spec.Reference)
	require.Equal(t, "none", spec.Network)
	require.Equal(t, "instance-1", spec.Labels["builder.agent"])
	require.Len(t, runtime.removed, 1)
	entries, err := os.ReadDir(filepath.Join(data, "agent", "sandboxes"))
	require.NoError(t, err)
	require.Empty(t, entries)
}

// Another cgroup driver, or a cgroup elsewhere, refuses the agent's start (B88).
func TestTheStartCheckRefusesWhatIsNotProven(t *testing.T) {
	t.Parallel()
	runtime, _, err := proves(t, func(runtime *fakeRuntime) { runtime.driver = "cgroupfs" })
	require.ErrorContains(t, err, "the cgroupfs cgroup driver")
	require.Empty(t, runtime.specs, "no probe on an unproven driver")

	runtime, _, err = proves(t, func(runtime *fakeRuntime) { runtime.noScope = true })
	require.ErrorContains(t, err, "the sandbox's cgroup is not at "+runtime.cgroups.Path("id-"+runtime.specs[0].Name))
	require.Len(t, runtime.removed, 1)
}

// A runtime that names no cgroup driver cannot give the evidence read from the host's cgroups, so
// the agent does not start on it (B88, B149).
func TestTheStartCheckRefusesARuntimeThatNamesNoCgroupDriver(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: struct{ containers.Sandboxes }{runtime}, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	require.ErrorContains(t, executor.Prove(t.Context(), "example.com/agent:1", "sha256:agent", execute.Limits{}), "names no cgroup driver")
	require.Empty(t, runtime.specs, "no probe")
}
