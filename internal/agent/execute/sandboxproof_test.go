package execute_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/runner/protocol"
)

// provesSandbox runs the start check where the evidence is the runner's word, against a runtime
// whose probe writes userMap and ends with status and word.
func provesSandbox(t *testing.T, userMap string, status int, word protocol.Evidence) (*fakeRuntime, string, error) {
	t.Helper()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, noScope: true, script: func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.send(protocol.Output(userMap))
		runner.send(protocol.Exited{Status: status, At: time.Now(), Evidence: word})
	}}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "agent", "bin", "builder-1"),
		Runtime: runtime, Evidence: execute.RunnersWord{}, Logs: logsOf(t, data),
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	limits := execute.Limits{CPUs: 8, Memory: 1 << 34, Processes: 4096, Tmpfs: 1 << 30}
	return runtime, data, executor.Prove(t.Context(), "example.com/agent:1", "sha256:agent", limits)
}

// The user map of a sandbox with a user namespace of its own, and the runner's figures.
const ownUsers = "         0    1310720      65536\n"

var counted = protocol.Evidence{Processes: 2}

// Where the evidence is the runner's the start check runs a command in a sandbox as a run gets it,
// of no project, and leaves nothing behind (B156).
func TestTheStartCheckProvesASandbox(t *testing.T) {
	t.Parallel()
	runtime, data, err := provesSandbox(t, ownUsers, 0, counted)
	require.NoError(t, err)
	require.Equal(t, []string{"cat", "/proc/self/uid_map"}, runtime.job.Command)
	spec := runtime.specs[0]
	require.Equal(t, "sha256:agent", spec.Image)
	require.Equal(t, "example.com/agent:1", spec.Reference)
	require.InDelta(t, 8, spec.CPUs, 0)
	require.Equal(t, int64(1<<34), spec.Memory)
	require.Equal(t, int64(1<<30), spec.Tmpfs)
	targets := []string{}
	for _, mount := range spec.Mounts {
		targets = append(targets, mount.Target)
	}
	require.Equal(t, []string{"/workspace", "/run/builder", "/opt/builder/builder", "/opt/builder/inputs", "/opt/builder/outputs"}, targets)
	require.Len(t, runtime.removed, 1)
	entries, err := os.ReadDir(filepath.Join(data, "agent", "sandboxes"))
	require.NoError(t, err)
	require.Empty(t, entries)
}

// A sandbox whose root is the node's, a command that fails and a figure nobody read refuse the
// agent's start.
func TestTheStartCheckRefusesASandboxThatIsNotProven(t *testing.T) {
	t.Parallel()
	for refusal, probe := range map[string]struct {
		userMap string
		status  int
		word    protocol.Evidence
	}{
		"no user namespace of its own": {userMap: "         0          0 4294967295\n", word: counted},
		"ended with status 1":          {userMap: ownUsers, status: 1, word: counted},
		"the sandbox's processes":      {userMap: ownUsers, word: protocol.Evidence{Processes: protocol.Unknown}},
		"the sandbox's memory kills":   {userMap: ownUsers, word: protocol.Evidence{Processes: 2, OOMKills: protocol.Unknown}},
	} {
		runtime, _, err := provesSandbox(t, probe.userMap, probe.status, probe.word)
		require.ErrorContains(t, err, refusal)
		require.Len(t, runtime.removed, 1, refusal)
	}
}
