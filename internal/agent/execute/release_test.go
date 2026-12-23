package execute_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runner/protocol"
)

// lockDown leaves what a job of the agent's uid can leave in a workspace: a directory without any
// permission, a tree without write permission, and a link to a directory outside.
func lockDown(t *testing.T, workspace, outside string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "closed", "inner"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "closed", "inner", "file"), []byte("x"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "readonly", "deep"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "readonly", "deep", "file"), []byte("x"), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "outside")))
	require.NoError(t, os.Chmod(filepath.Join(workspace, "closed", "inner"), 0o000))
	require.NoError(t, os.Chmod(filepath.Join(workspace, "closed"), 0o000))
	for _, directory := range []string{"readonly/deep", "readonly"} { // chmod -R a-w
		require.NoError(t, os.Chmod(filepath.Join(workspace, directory), 0o555)) //nolint:gosec // G302: what chmod -R a-w leaves
	}
}

// deepTree builds below parent what a job can build without ever naming a long path: levels
// directories of the name, each opened from the one above, the deepest without permission.
func deepTree(t *testing.T, parent, name string, levels int) {
	t.Helper()
	root, err := os.OpenRoot(parent)
	require.NoError(t, err)
	for range levels {
		require.NoError(t, root.Mkdir(name, 0o750))
		next, err := root.OpenRoot(name)
		require.NoError(t, err)
		require.NoError(t, root.Close())
		root = next
	}
	require.NoError(t, root.WriteFile("file", []byte("x"), 0o600))
	require.NoError(t, root.Mkdir("closed", 0o000))
	require.NoError(t, root.Close())
}

// Directories wider than one listing's batch, at the top and below it, are removed: the removal
// lists a batch at a time and opens the directory afresh after each.
func TestAReleaseRemovesDirectoriesWiderThanABatch(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(*fakeRuntime) {})
	directory := filepath.Join(run.data, "agent", "sandboxes", run.sandbox.String())
	wide := filepath.Join(directory, "workspace", "wide")
	require.NoError(t, os.MkdirAll(filepath.Join(wide, "below"), 0o750))
	for index := range 2*1024 + 100 { // past two batches of 1 024, in both directories
		name := "f" + strconv.Itoa(index)
		require.NoError(t, os.WriteFile(filepath.Join(wide, name), nil, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(wide, "below", name), nil, 0o600))
	}
	require.NoError(t, os.Mkdir(filepath.Join(wide, "below", "closed"), 0o000))
	require.NoError(t, run.result.Release(t.Context()))
	require.NoDirExists(t, directory)
}

// pathMaximum is the platform's PATH_MAX: 4096 on Linux, 1024 on macOS, whose deep directories
// are slow to build; a tree of short names goes just past it.
func pathMaximum() int {
	if runtime.GOOS == "linux" {
		return 4096
	}
	return 1024
}

// Trees deeper than PATH_MAX, by many short names and by few long ones, are removed: nothing
// is reached by a long path (B90).
func TestAReleaseRemovesTreesDeeperThanAPathCanName(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(*fakeRuntime) {})
	directory := filepath.Join(run.data, "agent", "sandboxes", run.sandbox.String())
	deepTree(t, filepath.Join(directory, "workspace"), "d", 2500)                    // 5 000 bytes of path
	deepTree(t, filepath.Join(directory, "workspace"), strings.Repeat("n", 200), 32) // 6 432 bytes of path
	require.NoError(t, run.result.Release(t.Context()))
	require.NoDirExists(t, directory)

	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}}
	left := filepath.Join(data, "agent", "sandboxes", "s1")
	require.NoError(t, os.MkdirAll(left, 0o750))
	deepTree(t, left, "d", pathMaximum()/2+100)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	require.NoError(t, executor.RemoveLeftovers(t.Context()))
	require.NoDirExists(t, left)
}

// A job that left directories without permission in its workspace does not keep its sandbox:
// the release opens them up and removes them, and follows no link out of it (B90).
func TestAReleaseRemovesWhatAJobLockedDown(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(*fakeRuntime) {})
	directory := filepath.Join(run.data, "agent", "sandboxes", run.sandbox.String())
	outside := filepath.Join(run.data, "outside")
	require.NoError(t, os.MkdirAll(outside, 0o500))
	lockDown(t, filepath.Join(directory, "workspace"), outside)
	require.NoError(t, os.Chmod(filepath.Join(directory, "workspace"), 0o000), "the job closes its own workspace too")
	require.NoError(t, run.result.Release(t.Context()))
	require.NoDirExists(t, directory)
	info, err := os.Stat(outside)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o500), info.Mode().Perm(), "a link is never followed")
	require.NoError(t, os.Chmod(outside, 0o700)) //nolint:gosec // G302: the test's cleanup removes it
}

// The leftovers of a sandbox go in the release's order, and a step that fails keeps the ones after
// it: a container still there keeps its network and its directory for the next call (B86).
func TestLeftoversGoInOrder(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{
		t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, failRemovals: 1,
		leftovers:    []containers.ContainerSummary{{ID: "old", Labels: map[string]string{"builder.sandbox": "s1"}}},
		leftNetworks: []containers.NetworkSummary{{ID: "n", Name: "builder-sandbox-s1", Labels: map[string]string{"builder.sandbox": "s1"}}},
	}
	left := filepath.Join(data, "agent", "sandboxes", "s1")
	require.NoError(t, os.MkdirAll(filepath.Join(left, "workspace"), 0o750))
	lockDown(t, filepath.Join(left, "workspace"), data)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	require.ErrorContains(t, executor.RemoveLeftovers(t.Context()), "the daemon is busy")
	require.Empty(t, runtime.removedNets, "the network waits for its container")
	require.DirExists(t, left, "the directory waits for its container")
	require.NoError(t, executor.RemoveLeftovers(t.Context()))
	require.Equal(t, []string{"old"}, runtime.removed)
	require.Equal(t, []string{"builder-sandbox-s1"}, runtime.removedNets)
	require.NoDirExists(t, left)
}

// A sandbox is held from the start of its prepare: a removal of leftovers while its workspace is
// checked out, before its container exists, leaves it alone.
func TestASandboxBeingPreparedIsNoLeftover(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	sandbox := uuid.New()
	runtime := &fakeRuntime{
		t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript,
		leftNetworks: []containers.NetworkSummary{{Name: "builder-sandbox-" + sandbox.String(), Labels: map[string]string{"builder.sandbox": sandbox.String()}}},
	}
	var executor *execute.Executor
	var during error
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(_ context.Context, _ execute.Assignment, workspace string) error {
			during = executor.RemoveLeftovers(t.Context())
			_, err := os.Stat(workspace)
			return err
		},
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	result := executor.Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: sandbox, Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.NoError(t, during)
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	require.Empty(t, runtime.removedNets, "its network was not taken for a leftover")
	require.NoError(t, result.Release(t.Context()))
}

// The caller's end ends a release's wait between attempts; the removal itself is not cut short.
func TestTheCallersEndEndsAReleasesBackoff(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript}
	executor, err := execute.New(execute.Shortened(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	}, time.Second, time.Hour))
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	result := executor.Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	runtime.mutex.Lock()
	runtime.failRemovals = 10
	runtime.mutex.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	began := time.Now()
	require.ErrorContains(t, result.Release(ctx), "the daemon is busy")
	require.Less(t, time.Since(began), 5*time.Second, "not the hour's backoff")
}

// A resync and a release of the same sandbox at once share nothing unsynchronised (run with -race).
func TestAResyncDuringAReleaseIsNoRace(t *testing.T) {
	t.Parallel()
	run := unreleased(t, time.Minute, greenScript, func(*fakeRuntime) {})
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		for range 50 {
			run.executor.Resync(t.Context())
		}
	}()
	go func() {
		defer wait.Done()
		_ = run.result.Release(t.Context())
	}()
	wait.Wait()
}

// The runtime's oom event that comes while the agent waits for the echo decides too: the fast
// path reads it just before the verdict (B88).
func TestAnOOMEventDuringTheEchoDecides(t *testing.T) {
	t.Parallel()
	result, runtime, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.exited(0)
		if probe, ok := runner.read(protocol.TypeProbe); ok {
			runner.runtime.executor().ContainerOOM(runner.id)
			runner.send(protocol.Echo{Nonce: probe.(protocol.Probe).Nonce})
		}
	})
	require.False(t, runtime.killed, "the fast path")
	require.Equal(t, execute.SummaryKilledForMemory, result.Outcome.Summary)
}

// After a die event the runner's frames are still consumed: more than the session's queue holds,
// a late `exited` among them, all count (B88).
func TestFramesAfterADieEventAreAllConsumed(t *testing.T) {
	t.Parallel()
	chunk := string(make([]byte, 100))
	result, _, output := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.runtime.executor().ContainerDied(runner.id)
		time.Sleep(50 * time.Millisecond) // the agent follows the die event first
		for range 100 {
			runner.send(protocol.Output(chunk))
		}
		runner.exited(0)
		runner.echo()
		runner.read(protocol.TypeStop)
	})
	require.Len(t, output, 100*len(chunk))
	require.NotNil(t, result.Stages.Command, "the late exited counted")
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
}
