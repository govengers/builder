package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// boundedCaches is a project's image caches with entries of 100 bytes each, and the services of
// one process over them.
type boundedCaches struct {
	images       string
	executions   *ExecutionService
	housekeeping *HousekeepingService
	project      uuid.UUID
}

func newBoundedCaches(t *testing.T, bound int64) boundedCaches {
	t.Helper()
	data := t.TempDir()
	executions := &ExecutionService{caches: filepath.Join(data, cachesDirectory), cacheUse: newImageCacheUse()}
	project := uuid.Must(uuid.NewV7())
	return boundedCaches{
		images:       filepath.Join(data, cachesDirectory, project.String(), imageCachesDirectory),
		executions:   executions,
		housekeeping: &HousekeepingService{executions: executions, now: time.Now, cacheBound: bound},
		project:      project,
	}
}

// entry writes an entry of 100 bytes into an image's cache, last used age ago, and answers it.
func (c boundedCaches) entry(t *testing.T, image byte, cache, name string, age time.Duration) string {
	t.Helper()
	file := filepath.Join(c.images, strings.Repeat(string(image), 64), cache, name[:2], name)
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
	require.NoError(t, os.WriteFile(file, []byte(strings.Repeat("x", 100)), 0o600))
	used := time.Now().Add(-age)
	require.NoError(t, os.Chtimes(file, used, used))
	return file
}

// bound runs the eviction and answers the pass's report.
func (c boundedCaches) bound(t *testing.T) *passReport {
	t.Helper()
	images, err := os.OpenRoot(c.images)
	require.NoError(t, err)
	defer func() { _ = images.Close() }()
	report := newPassReport()
	require.NoError(t, c.housekeeping.boundImageCaches(t.Context(), images, c.project, report))
	return report
}

// A project's image caches over their bound lose their oldest entries, across every image, down
// to 90 % of the bound; an entry used within the hour and a cache's own files stay; the eviction
// is on the pass's event (B70).
func TestTheOldestEntriesOfAProjectsImageCachesGoDownToTheBound(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 1000)
	formerImage := caches.entry(t, 'a', "go-build", "aa-d", 30*time.Hour)
	older := caches.entry(t, 'b', "golangci-lint", "bb-d", 20*time.Hour)
	var kept []string
	for index, age := range []time.Duration{10, 9, 8, 7, 6, 5, 4, 3} {
		kept = append(kept, caches.entry(t, 'b', "go-build", string(rune('c'+index))+"c-d", age*time.Hour))
	}
	recent := caches.entry(t, 'b', "go-build", "ff-d", time.Minute)
	readme := filepath.Join(caches.images, strings.Repeat("b", 64), "go-build", "README")
	require.NoError(t, os.WriteFile(readme, []byte(strings.Repeat("r", 100)), 0o600))
	old := time.Now().Add(-100 * time.Hour)
	require.NoError(t, os.Chtimes(readme, old, old))
	// 1200 bytes against a bound of 1000: 300 must go, the three oldest entries.

	report := caches.bound(t)

	require.NoFileExists(t, formerImage, "the oldest, of an image the project left")
	require.NoFileExists(t, older)
	require.NoFileExists(t, kept[0])
	for _, file := range append(kept[1:], recent, readme) {
		require.FileExists(t, file)
	}
	require.Len(t, report.cacheEvictions, 1)
	eviction := report.cacheEvictions[0]
	require.Equal(t, caches.project.String(), eviction["project"])
	require.Equal(t, 3, eviction["files"])
	require.Equal(t, int64(300), eviction["bytes"])
	require.Equal(t, int64(1200), eviction["bytes_before"])
	require.GreaterOrEqual(t, eviction["oldest_seconds"], int64(30*3600-60))
}

// A project within its bound loses nothing, and one whose only old entries are too young waits.
func TestAProjectWithinItsBoundLosesNothing(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 1000)
	entry := caches.entry(t, 'a', "go-build", "aa-d", 30*time.Hour)
	require.Empty(t, caches.bound(t).cacheEvictions)
	require.FileExists(t, entry)

	young := newBoundedCaches(t, 100)
	files := []string{young.entry(t, 'a', "go-build", "aa-d", time.Minute), young.entry(t, 'a', "go-build", "bb-d", 2*time.Minute)}
	young.bound(t)
	for _, file := range files {
		require.FileExists(t, file, "used within the hour: a build may read it")
	}
}

// A project whose caches a run uses loses nothing: no entry goes while a build may read it.
func TestAProjectARunUsesLosesNoEntry(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 100)
	entries := []string{caches.entry(t, 'a', "go-build", "aa-d", 30*time.Hour), caches.entry(t, 'b', "go-build", "bb-d", 20*time.Hour)}
	run := uuid.Must(uuid.NewV7())
	require.NoError(t, caches.executions.cacheUse.acquire(t.Context(), run, caches.project, imageCacheKey(caches.project, strings.Repeat("b", 64))))

	report := caches.bound(t)

	for _, entry := range entries {
		require.FileExists(t, entry)
	}
	require.Equal(t, "a run uses the project's caches", report.cacheEvictions[0]["stopped"])
	caches.executions.cacheUse.release(run)
	caches.bound(t)
	require.NoFileExists(t, entries[0], "its run gone, the eviction runs")
}

// A run that wants its caches while an eviction holds the project waits for that batch.
func TestARunWaitsForTheEvictionsBatch(t *testing.T) {
	t.Parallel()
	use := newImageCacheUse()
	project := uuid.Must(uuid.NewV7())
	release, claimed := use.claimProject(project)
	require.True(t, claimed)
	acquired := make(chan error, 1)
	go func() {
		acquired <- use.acquire(context.WithoutCancel(t.Context()), uuid.Must(uuid.NewV7()), project, imageCacheKey(project, "x"))
	}()
	select {
	case err := <-acquired:
		t.Fatalf("the run took its caches during the eviction's batch (%v)", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	require.NoError(t, <-acquired)
	_, claimed = use.claimProject(project)
	require.False(t, claimed, "a project a run uses is not claimed")
}
