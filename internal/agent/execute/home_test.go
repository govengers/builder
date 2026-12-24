package execute_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

func homeExecutor(t *testing.T, data string, runtime *fakeRuntime) *execute.Executor {
	t.Helper()
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Logs: logsOf(t, data), Instance: "instance-1", RunnerBinary: "builder",
		Runtime: runtime, Cgroups: runtime.cgroups,
		Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	return executor
}

// A home the runtime refuses as too large ends the run errored with words about the image, and the
// sandbox's home goes with the sandbox (B178).
func TestAHomeTooLargeIsSaidOfTheImage(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	runtime := &fakeRuntime{
		t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")},
		startErr: fmt.Errorf("too many bytes, at .cache/x: %w", containers.ErrImageHome),
	}
	sandbox := uuid.New()

	result := homeExecutor(t, data, runtime).Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: sandbox, Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})

	assert.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	assert.Contains(t, result.Outcome.Summary, "the image's home is over 2 GiB or 200000 entries, or nests over 100 directories deep")
	home := filepath.Join(data, "agent", "sandboxes", sandbox.String(), "home")
	require.Len(t, runtime.specs, 1)
	assert.Equal(t, containers.Mount{Source: home, Target: model.SandboxHome}, runtime.specs[0].Home)
	assert.DirExists(t, home)
	require.NoError(t, result.Release(t.Context()))
	assert.NoDirExists(t, home)
}

// An agent that died while a home was being copied leaves part of it: files and directories with
// the image's bits, and links. The next start removes all of it and follows no link.
func TestAHalfCopiedHomeGoesAtTheNextStart(t *testing.T) {
	t.Parallel()
	data := shortDirectory(t)
	outside := filepath.Join(data, "outside")
	require.NoError(t, os.MkdirAll(outside, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(outside, "kept"), []byte("x"), 0o600))
	home := filepath.Join(data, "agent", "sandboxes", "s1", "home")
	require.NoError(t, os.MkdirAll(filepath.Join(home, "read-only", "below"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(home, "read-only", "half"), []byte("ha"), 0o600))
	require.NoError(t, os.Symlink(outside, filepath.Join(home, "read-only", "out")))
	require.NoError(t, os.Chmod(filepath.Join(home, "read-only", "below"), 0))
	require.NoError(t, os.Chmod(filepath.Join(home, "read-only"), 0o500)) //nolint:gosec // G302: what an image may give a directory
	runtime := &fakeRuntime{
		t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")},
		leftovers: []containers.ContainerSummary{{ID: "old", Labels: map[string]string{"builder.sandbox": "s1"}}},
	}

	require.NoError(t, homeExecutor(t, data, runtime).RemoveLeftovers(t.Context()))

	assert.Equal(t, []string{"old"}, runtime.removed)
	assert.NoDirExists(t, filepath.Join(data, "agent", "sandboxes", "s1"))
	assert.FileExists(t, filepath.Join(outside, "kept"))
}
