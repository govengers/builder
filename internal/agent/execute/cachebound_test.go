package execute_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/imagecache"
)

// entry writes a file below the image's caches (name relative to them), last used at used, and
// answers its path.
func (a cachedAgent) entry(t *testing.T, image, name string, used time.Time) string {
	t.Helper()
	file := filepath.Join(a.imageCaches(image), name)
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
	require.NoError(t, os.Chtimes(file, used, used))
	return file
}

// entries writes count entries of the image's go-build, the first last used at oldest, each later
// one an hour after it.
func (a cachedAgent) entries(t *testing.T, image, prefix string, count int, oldest time.Time) []string {
	t.Helper()
	files := make([]string, 0, count)
	for index := range count {
		name := fmt.Sprintf("%s%02d-d", prefix, index)
		files = append(files, a.entry(t, image, filepath.Join("go-build", name[:2], name), oldest.Add(time.Duration(index)*time.Hour)))
	}
	return files
}

// block is what one small file takes on this disk.
func block(t *testing.T) int64 {
	t.Helper()
	sample := filepath.Join(t.TempDir(), "sample")
	require.NoError(t, os.WriteFile(sample, []byte("x"), 0o600))
	information, err := os.Lstat(sample)
	require.NoError(t, err)
	return imagecache.Blocks(information)
}

// A project's image caches over the agent's bound lose their oldest entries, across every image,
// down to 90 % of it: an entry used within the hour, a cache's own files and the downloads stay
// (B70, B90).
func TestTheAgentBoundsEachProjectsImageCaches(t *testing.T) {
	t.Parallel()
	agent := newBoundedAgent(t, 10*block(t))
	require.NoError(t, agent.execute(t, "golang:old").Release(t.Context()))
	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	now := time.Now()
	left := agent.entries(t, "golang:old", "a", 6, now.Add(-20*time.Hour))
	kept := agent.entries(t, "golang:new", "b", 6, now.Add(-14*time.Hour))
	fresh := agent.entry(t, "golang:new", "go-build/cc/cc-fresh", now.Add(-30*time.Minute))
	own := agent.entry(t, "golang:old", "go-build/README", now.Add(-30*time.Hour))
	download := filepath.Join(agent.data, "cache", agent.project.String(), "go-mod", "module.zip")
	require.NoError(t, os.MkdirAll(filepath.Dir(download), 0o750))
	require.NoError(t, os.WriteFile(download, []byte("x"), 0o600))
	require.NoError(t, os.Chtimes(download, now.Add(-30*time.Hour), now.Add(-30*time.Hour)))

	evictions, err := agent.executor.BoundCaches(t.Context(), now)

	require.NoError(t, err)
	require.Len(t, evictions, 1)
	require.Equal(t, agent.project.String(), evictions[0].Project)
	require.Equal(t, 5, evictions[0].Files, "14 files of a bound of 10 go down to 9: the five oldest")
	for _, file := range left[:5] {
		require.NoFileExists(t, file, "the oldest, of the image the project left")
	}
	for _, file := range append(append(kept, left[5]), fresh, own, download) {
		require.FileExists(t, file)
	}
}

// An entry a sandbox executing now may have read stays: Go marks a lookup by the entry's time only
// when it is an hour old, so an entry goes only when its time plus an hour lies before the start of
// every sandbox that mounts its image; once the sandbox is gone, it goes (B70).
func TestASandboxThatExecutesHoldsBackTheEntriesItMayHaveRead(t *testing.T) {
	t.Parallel()
	agent := newBoundedAgent(t, 2*block(t))
	running := agent.execute(t, "golang:old")
	require.NoError(t, agent.execute(t, "golang:new").Release(t.Context()))
	written := time.Now().Add(-10 * time.Minute) // an hour old only after the sandbox began
	held := agent.entries(t, "golang:old", "a", 3, written)
	taken := agent.entries(t, "golang:new", "b", 3, written)
	later := time.Now().Add(3 * time.Hour) // every entry untouched for an hour by the bound's clock

	_, err := agent.executor.BoundCaches(t.Context(), later)

	require.NoError(t, err)
	for _, file := range held {
		require.FileExists(t, file, "its image's sandbox began before the entry was an hour old")
	}
	for _, file := range taken {
		require.NoFileExists(t, file, "no sandbox of its image executes")
	}

	require.NoError(t, running.Release(t.Context()))
	_, err = agent.executor.BoundCaches(t.Context(), later)
	require.NoError(t, err)
	gone := 0
	for _, file := range held {
		if _, err := os.Lstat(file); err != nil {
			gone++
		}
	}
	require.Positive(t, gone, "its sandbox gone, they go")
}

// A project measured far under the bound is not walked again within the hour (B70).
func TestAProjectFarUnderTheAgentsBoundIsWalkedHourly(t *testing.T) {
	t.Parallel()
	agent := newBoundedAgent(t, 10*block(t))
	require.NoError(t, agent.execute(t, "golang:old").Release(t.Context()))
	now := time.Now()
	agent.entries(t, "golang:old", "a", 2, now.Add(-20*time.Hour))

	first, err := agent.executor.BoundCaches(t.Context(), now)
	require.NoError(t, err)
	require.False(t, first[0].Skipped)
	require.Positive(t, first[0].Walked)
	again, err := agent.executor.BoundCaches(t.Context(), now.Add(imagecache.WalkAge-time.Minute))
	require.NoError(t, err)
	require.True(t, again[0].Skipped, "under 80 % of its bound within the hour")
	later, err := agent.executor.BoundCaches(t.Context(), now.Add(imagecache.WalkAge))
	require.NoError(t, err)
	require.False(t, later[0].Skipped)
}
