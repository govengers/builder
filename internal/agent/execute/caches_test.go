package execute_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

// cachedAgent is an agent's executor whose runtime knows three images, and one project.
type cachedAgent struct {
	data     string
	executor *execute.Executor
	project  uuid.UUID
}

var cachedDigests = map[string]string{
	"golang:old": "sha256:" + strings.Repeat("a", 64), "golang:new": "sha256:" + strings.Repeat("b", 64), "golang:mid": "sha256:" + strings.Repeat("c", 64),
}

func newCachedAgent(t *testing.T) cachedAgent {
	t.Helper()
	return newBoundedAgent(t, 0)
}

// newBoundedAgent is a cachedAgent whose image caches are bounded to bound bytes per project (the
// default when 0).
func newBoundedAgent(t *testing.T, bound int64) cachedAgent {
	t.Helper()
	data := shortDirectory(t)
	runtime := &fakeRuntime{t: t, cgroups: execute.Cgroups{Root: filepath.Join(data, "cgroup")}, script: greenScript, digests: cachedDigests}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime, Cgroups: runtime.cgroups,
		Logs: logsOf(t, data), Checkout: runtime.checkout, Shutdown: t.Context(), CacheProjectMaximumBytes: bound,
	})
	require.NoError(t, err)
	runtime.executor = func() *execute.Executor { return executor }
	return cachedAgent{data: data, executor: executor, project: uuid.New()}
}

// execute runs a sandbox of image and answers its result, not released.
func (a cachedAgent) execute(t *testing.T, image string) execute.Result {
	t.Helper()
	result := a.executor.Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: a.project, Sandbox: uuid.New(), Image: image, Command: []string{"true"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
	})
	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	return result
}

// imageCaches is the directory of the project's caches of image.
func (a cachedAgent) imageCaches(image string) string {
	return model.ImageCaches(filepath.Join(a.data, "cache"), a.project, cachedDigests[image])
}

// usedAgo marks the image's caches as last used that long ago.
func (a cachedAgent) usedAgo(t *testing.T, image string, ago time.Duration) {
	t.Helper()
	used := time.Now().Add(-ago)
	require.NoError(t, os.Chtimes(a.imageCaches(image), used, used))
}

// The agent's sweep removes the caches of an image its sandboxes left more than two days after
// their last use, but never the project's newest, never a younger one, never the downloads; and
// the per-project caches an agent kept before they were the image's, which nothing mounts (B70, B90).
func TestTheAgentSweepsTheCachesOfImagesItLeft(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	for _, image := range []string{"golang:old", "golang:mid", "golang:new"} {
		require.NoError(t, agent.execute(t, image).Release(t.Context()))
	}
	agent.usedAgo(t, "golang:old", 3*24*time.Hour)
	agent.usedAgo(t, "golang:mid", 47*time.Hour)
	legacy := filepath.Join(agent.data, "cache", agent.project.String(), "go-build")
	require.NoError(t, os.MkdirAll(filepath.Join(legacy, "00"), 0o750))
	aside := filepath.Join(filepath.Dir(agent.imageCaches("golang:old")), ".removing-left-by-an-interrupted-sweep")
	require.NoError(t, os.MkdirAll(aside, 0o750))
	legacyAside := filepath.Join(agent.data, "cache", agent.project.String(), ".removing-go-build-left")
	require.NoError(t, os.MkdirAll(legacyAside, 0o750))

	removed, err := agent.executor.SweepCaches(t.Context(), time.Now())
	require.NoError(t, err)
	require.Equal(t, 2, removed, "the old image's caches and the per-project go-build")
	require.NoDirExists(t, agent.imageCaches("golang:old"), "left three days ago")
	require.DirExists(t, agent.imageCaches("golang:mid"), "left 47 hours ago")
	require.DirExists(t, agent.imageCaches("golang:new"), "the newest")
	require.NoDirExists(t, legacy, "mounted by nothing")
	require.NoDirExists(t, aside, "what an interrupted sweep moved aside")
	require.NoDirExists(t, legacyAside, "what an interrupted sweep moved aside of the per-project caches")
	require.DirExists(t, filepath.Join(agent.data, "cache", agent.project.String(), "go-mod"), "the downloads stay")

	agent.usedAgo(t, "golang:new", 30*24*time.Hour)
	agent.usedAgo(t, "golang:mid", 20*24*time.Hour)
	removed, err = agent.executor.SweepCaches(t.Context(), time.Now())
	require.NoError(t, err)
	require.Equal(t, 1, removed)
	require.DirExists(t, agent.imageCaches("golang:mid"), "the newest by its last use, however old")
}

// A sandbox's image caches are never swept while it exists, however long ago its start was: the
// use counts from the sandbox's start until its container is gone, not from the time of any entry
// (Go refreshes an entry's time only hourly), and its release lets the sweep take them (B70).
func TestTheAgentNeverSweepsTheCachesASandboxMounts(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	running := agent.execute(t, "golang:old")
	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	agent.usedAgo(t, "golang:old", 10*24*time.Hour)

	removed, err := agent.executor.SweepCaches(t.Context(), time.Now())
	require.NoError(t, err)
	require.Zero(t, removed)
	require.DirExists(t, agent.imageCaches("golang:old"), "its sandbox still exists")

	require.NoError(t, running.Release(t.Context()))
	removed, err = agent.executor.SweepCaches(t.Context(), time.Now())
	require.NoError(t, err)
	require.Equal(t, 1, removed, "its sandbox gone, they go")
	require.NoDirExists(t, agent.imageCaches("golang:old"))
}

// A sandbox of an image whose caches were swept makes them afresh.
func TestASweptImageGetsFreshCaches(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	require.NoError(t, agent.execute(t, "golang:old").Release(t.Context()))
	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	require.NoError(t, os.WriteFile(filepath.Join(agent.imageCaches("golang:old"), "go-build", "entry"), []byte("x"), 0o600))
	agent.usedAgo(t, "golang:old", 3*24*time.Hour)
	_, err := agent.executor.SweepCaches(t.Context(), time.Now())
	require.NoError(t, err)

	require.NoError(t, agent.execute(t, "golang:old").Release(t.Context()))
	entries, err := os.ReadDir(filepath.Join(agent.imageCaches("golang:old"), "go-build"))
	require.NoError(t, err)
	require.Empty(t, entries)
}

// The sweep ends its claim only once the directory is moved aside: a sandbox the claim's end lets
// in makes a fresh directory and never mounts the one being removed.
func TestTheSweepEndsItsClaimOnlyOnceTheCachesAreAside(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(parent, "caches", "go-build"), 0o750))
	moved := false
	require.NoError(t, execute.Discard(&execute.Executor{}, parent, "caches", func() {
		moved = true
		_, err := os.Lstat(filepath.Join(parent, "caches"))
		require.True(t, os.IsNotExist(err), "the name is free when a waiting sandbox goes on")
	}))
	require.True(t, moved)
	entries, err := os.ReadDir(parent)
	require.NoError(t, err)
	require.Empty(t, entries, "and the moved directory is removed")
}

// A stopped sweep removes nothing more: a stop waits for one removal at most.
func TestAStoppedSweepRemovesNothingMore(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	for _, image := range []string{"golang:old", "golang:new"} {
		require.NoError(t, agent.execute(t, image).Release(t.Context()))
	}
	agent.usedAgo(t, "golang:old", 3*24*time.Hour)
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	removed, err := agent.executor.SweepCaches(stopped, time.Now())
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, removed)
	require.DirExists(t, agent.imageCaches("golang:old"))
}
