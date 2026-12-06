package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// The agent's background work sweeps its caches on its own: an image's caches left three days ago
// go without anything else calling the sweep (B70, B90).
func TestTheAgentsBackgroundSweepsItsCaches(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeBeforeTheContainer{}, Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: checkoutNever,
	})
	require.NoError(t, err)
	project, caches := uuid.New(), filepath.Join(data, "cache")
	old, newest := model.ImageCaches(caches, project, "sha256:"+strings.Repeat("a", 64)), model.ImageCaches(caches, project, "sha256:"+strings.Repeat("b", 64))
	for directory, ago := range map[string]time.Duration{old: 72 * time.Hour, newest: time.Hour} {
		require.NoError(t, os.MkdirAll(filepath.Join(directory, "go-build"), 0o750))
		used := time.Now().Add(-ago)
		require.NoError(t, os.Chtimes(directory, used, used))
	}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{
		Executor: executor, Runtime: runtimeBeforeTheContainer{}, Objects: objectsAtHand{}, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		SweepInterval: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- executions.Background(ctx) }()
	require.Eventually(t, func() bool { _, err := os.Stat(old); return os.IsNotExist(err) }, 10*time.Second, 10*time.Millisecond)
	require.DirExists(t, newest)
	cancel()
	require.ErrorIs(t, <-ended, context.Canceled)
}

// The agent's background work bounds its image caches on its own: a project over
// CACHE_PROJECT_MAXIMUM_GIBIBYTES loses its oldest entries without anything else calling the bound
// (B70, B90).
func TestTheAgentsBackgroundBoundsItsCaches(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	sample := filepath.Join(t.TempDir(), "sample")
	require.NoError(t, os.WriteFile(sample, []byte("x"), 0o600))
	information, err := os.Lstat(sample)
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeBeforeTheContainer{}, Cgroups: execute.Cgroups{Root: "/sys/fs/cgroup"}, Logs: logs, Checkout: checkoutNever,
		CacheProjectMaximumBytes: 2 * imagecache.Blocks(information), // two small files
	})
	require.NoError(t, err)
	image := model.ImageCaches(filepath.Join(data, "cache"), uuid.New(), "sha256:"+strings.Repeat("a", 64))
	entries := make([]string, 0, 4)
	for index := range 4 {
		entry := filepath.Join(image, "go-build", "0"+string(rune('a'+index)), "0"+string(rune('a'+index))+"-d")
		require.NoError(t, os.MkdirAll(filepath.Dir(entry), 0o750))
		require.NoError(t, os.WriteFile(entry, []byte("x"), 0o600))
		used := time.Now().Add(-2 * time.Hour) // untouched for an hour: the eviction may take it
		require.NoError(t, os.Chtimes(entry, used, used))
		entries = append(entries, entry)
	}
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{
		Executor: executor, Runtime: runtimeBeforeTheContainer{}, Objects: objectsAtHand{}, Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		BoundInterval: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- executions.Background(ctx) }()
	require.Eventually(t, func() bool {
		left := 0
		for _, entry := range entries {
			if _, err := os.Stat(entry); err == nil {
				left++
			}
		}
		return left <= 1 // four over a bound of two go down to 90 % of it
	}, 10*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-ended, context.Canceled)
}

// checkoutNever is a checkout nothing in the test calls.
func checkoutNever(context.Context, execute.Assignment, string) error {
	panic("no checkout in a sweep")
}
