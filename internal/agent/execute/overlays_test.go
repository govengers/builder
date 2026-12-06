package execute_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

// testAgent is an agent's executor on a fake runtime, and one project.
type testAgent struct {
	data     string
	executor *execute.Executor
	runtime  *fakeRuntime
	project  uuid.UUID
}

// newTestAgent is a testAgent whose one-shot containers run the agent's image.
func newTestAgent(t *testing.T) testAgent {
	t.Helper()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Logs: logsOf(t, data), Checkout: runtime.checkout, Shutdown: t.Context(), AgentImage: "example.com/agent:1",
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	return testAgent{data: data, executor: executor, runtime: runtime, project: uuid.New()}
}

// execute runs a sandbox and answers its result, not released.
func (a testAgent) execute(t *testing.T) (execute.Result, uuid.UUID) {
	t.Helper()
	sandbox := uuid.New()
	result := a.executor.Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: a.project, Sandbox: sandbox, Image: reference, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	return result, sandbox
}

// Every cache is an overlay volume of the runtime over the agent's empty lower (the first
// generation starts empty, B94), its upper and work directories the sandbox's own, mounted at
// /cache/<name>; nothing of M1's caches below <data>/cache is made or mounted.
func TestEveryCacheIsAnOverlayOverTheEmptyLower(t *testing.T) {
	t.Parallel()
	agent := newTestAgent(t)
	result, sandbox := agent.execute(t)
	agent.runtime.mutex.Lock()
	volumes := agent.runtime.volumes
	spec := agent.runtime.specs[0]
	agent.runtime.mutex.Unlock()
	directory := filepath.Join(agent.data, "agent", "sandboxes", sandbox.String())
	require.Len(t, volumes, len(model.SandboxCaches))
	for _, cache := range model.SandboxCaches {
		name := "builder-sandbox-" + sandbox.String() + "-" + cache.Name
		require.Equal(t, engine.Overlay{
			Lower: filepath.Join(agent.data, "agent", "layers", ".empty"),
			Upper: filepath.Join(directory, "upper", cache.Name), Work: filepath.Join(directory, "work", cache.Name),
		}, volumes[name])
		require.Contains(t, spec.Mounts, engine.Mount{Source: name, Target: "/cache/" + cache.Name, Volume: true})
		require.DirExists(t, filepath.Join(directory, "upper", cache.Name))
	}
	require.DirExists(t, filepath.Join(agent.data, "agent", "layers", ".empty"))
	require.NoDirExists(t, filepath.Join(agent.data, "cache"), "M1's caches are not the agent's any more")

	require.NoError(t, result.Release(t.Context()))
	agent.runtime.mutex.Lock()
	defer agent.runtime.mutex.Unlock()
	require.Empty(t, agent.runtime.volumes, "the volumes go with their sandbox")
	require.NoDirExists(t, directory)
}

// A release moves the sandbox's work directories into the trash, which its uid cannot empty (the
// kernel's work/work, mode 000); at trashThreshold entries a one-shot container of the agent's
// image empties it, as uid 0 with CAP_DAC_OVERRIDE alone, mounting the trash only (B101).
func TestTheTrashTakesTheWorkDirectoriesAndIsEmptiedByAOneShot(t *testing.T) {
	t.Parallel()
	agent := newTestAgent(t)
	result, sandbox := agent.execute(t)
	require.NoError(t, result.Release(t.Context()))
	trash := filepath.Join(agent.data, "agent", "trash")
	entries, err := os.ReadDir(trash)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Contains(t, entries[0].Name(), sandbox.String())
	require.DirExists(t, filepath.Join(trash, entries[0].Name(), model.SandboxCaches[0].Name), "the work directories, whole")
	agent.runtime.mutex.Lock()
	require.Empty(t, agent.runtime.shots, "below the threshold nothing runs")
	agent.runtime.mutex.Unlock()

	for range execute.TrashThreshold - 1 {
		require.NoError(t, os.Mkdir(filepath.Join(trash, uuid.NewString()), 0o750))
	}
	result, _ = agent.execute(t)
	require.NoError(t, result.Release(t.Context()))
	require.Eventually(t, func() bool {
		agent.runtime.mutex.Lock()
		defer agent.runtime.mutex.Unlock()
		return len(agent.runtime.shots) == 1
	}, 5*time.Second, 10*time.Millisecond)
	agent.runtime.mutex.Lock()
	shot := agent.runtime.shots[0]
	agent.runtime.mutex.Unlock()
	require.Equal(t, imageID, shot.Image, "the agent's own image, by its id")
	require.Equal(t, []string{"CAP_DAC_OVERRIDE"}, shot.Capabilities)
	require.Equal(t, []string{trash}, shot.Binds, "the trash alone")
	require.Equal(t, []string{"/builder", "agent", "empty-trash", trash}, shot.Entrypoint)
}

// The trash's command empties <data>/agent/trash alone: every entry below it goes, directories
// without permission among them; it refuses any other path, a relative or unclean one, and a
// symlink named as the trash, whose target is never touched (B101).
func TestEmptyTrashEmptiesTheTrashAloneAndRefusesTheRest(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	trash := filepath.Join(data, "agent", "trash")
	require.NoError(t, os.MkdirAll(filepath.Join(trash, "s1", "work", "go-mod"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(trash, "s1", "work", "go-mod", "f"), []byte("x"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(trash, "s2"), 0o750))
	require.NoError(t, execute.EmptyTrash(trash))
	entries, err := os.ReadDir(trash)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.DirExists(t, trash, "the trash itself stays")

	outside := filepath.Join(data, "keep")
	require.NoError(t, os.MkdirAll(filepath.Join(outside, "x"), 0o750))
	for _, refused := range []string{
		"agent/trash", trash + "/", filepath.Join(data, "agent", "other"), filepath.Join(data, "trash"), filepath.Join(data, "agent", "trash", ".."),
	} {
		require.Error(t, execute.EmptyTrash(refused), refused)
	}
	linked := filepath.Join(t.TempDir(), "agent")
	require.NoError(t, os.MkdirAll(linked, 0o750))
	require.NoError(t, os.Symlink(outside, filepath.Join(linked, "trash")))
	require.ErrorContains(t, execute.EmptyTrash(filepath.Join(linked, "trash")), "symlink")
	require.DirExists(t, filepath.Join(outside, "x"), "the symlink's target is untouched")
}
