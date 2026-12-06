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

// boundedCaches is a project's image caches whose entries take one block each, and the services
// of one process over them; now is the housekeeping clock, the half hour of an hour, so an hour's
// bucket holds entries on both sides of the one-hour rule.
type boundedCaches struct {
	images       string
	executions   *ExecutionService
	housekeeping *HousekeepingService
	project      uuid.UUID
	now          time.Time
	block        int64
}

func newBoundedCaches(t *testing.T, blocks int64) boundedCaches {
	t.Helper()
	data := t.TempDir()
	executions := &ExecutionService{caches: filepath.Join(data, cachesDirectory), cacheUse: newImageCacheUse()}
	project := uuid.Must(uuid.NewV7())
	now := time.Now().Truncate(time.Hour).Add(30 * time.Minute)
	caches := boundedCaches{
		images: filepath.Join(data, cachesDirectory, project.String(), imageCachesDirectory), executions: executions,
		project: project, now: now,
	}
	caches.block = caches.blockOf(t)
	caches.housekeeping = &HousekeepingService{executions: executions, now: func() time.Time { return now }, cacheBound: blocks * caches.block}
	return caches
}

// blockOf is what one small file takes on this disk.
func (c boundedCaches) blockOf(t *testing.T) int64 {
	t.Helper()
	sample := filepath.Join(t.TempDir(), "sample")
	require.NoError(t, os.WriteFile(sample, []byte("x"), 0o600))
	information, err := os.Lstat(sample)
	require.NoError(t, err)
	return allocated(information)
}

// entry writes an entry into an image's cache, last used age before the clock, and answers it.
func (c boundedCaches) entry(t *testing.T, image byte, cache, name string, age time.Duration) string {
	t.Helper()
	file := filepath.Join(c.images, strings.Repeat(string(image), 64), cache, name[:2], name)
	require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
	used := c.now.Add(-age)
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

// A project's image caches over their bound lose their oldest entries, across every image, oldest
// first by time, down to 90 % of the bound, counted in the disk's blocks; an entry used within the
// hour and a cache's own files stay; the eviction is on the pass's event, apart from the removal
// of cache directories (B70).
func TestTheOldestEntriesOfAProjectsImageCachesGoDownToTheBound(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 10)
	formerImage := caches.entry(t, 'a', "go-build", "zz-d", 30*time.Hour) // sorts last, is the oldest
	older := caches.entry(t, 'b', "golangci-lint", "bb-d", 20*time.Hour)
	var kept []string
	for index, age := range []time.Duration{10, 9, 8, 7, 6, 5, 4, 3} {
		kept = append(kept, caches.entry(t, 'b', "go-build", string(rune('c'+index))+"c-d", age*time.Hour))
	}
	recent := caches.entry(t, 'b', "go-build", "yy-d", time.Minute)
	readme := filepath.Join(caches.images, strings.Repeat("b", 64), "go-build", "README")
	require.NoError(t, os.WriteFile(readme, []byte("r"), 0o600))
	old := caches.now.Add(-100 * time.Hour)
	require.NoError(t, os.Chtimes(readme, old, old))
	// 12 blocks against a bound of 10: 3 must go, the three oldest entries.

	report := caches.bound(t)

	require.NoFileExists(t, formerImage, "the oldest, of an image the project left")
	require.NoFileExists(t, older)
	require.NoFileExists(t, kept[0])
	for _, file := range append(kept[1:], recent, readme) {
		require.FileExists(t, file)
	}
	require.Len(t, report.cacheEvictions, 1)
	eviction := report.cacheEvictions[0]
	require.Equal(t, caches.project.String(), eviction.Project)
	require.Equal(t, 3, eviction.Files)
	require.Equal(t, 3*caches.block, eviction.Bytes, "in blocks")
	require.Equal(t, 12*caches.block, eviction.BytesBefore)
	require.Equal(t, int64(30*3600), eviction.OldestSeconds)
	require.Equal(t, 3, report.counts["cache_entry"], "a kind of its own, not a cache directory")
	require.Zero(t, report.counts["cache"])
}

// An entry used within the hour stays, though its hour is old enough to be taken: the rule holds
// for every entry, not only for whole hours.
func TestAnEntryUsedWithinTheHourStaysThoughItsHourGoes(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 1)
	old := caches.entry(t, 'a', "go-build", "aa-d", 70*time.Minute)   // the hour before the clock's, untouched for an hour
	young := caches.entry(t, 'a', "go-build", "bb-d", 50*time.Minute) // same hour, used within the hour
	caches.entry(t, 'a', "go-build", "cc-d", 3*time.Hour)

	caches.bound(t)

	require.NoFileExists(t, old)
	require.FileExists(t, young, "used within the hour: a build may read it")
}

// A project within its bound loses nothing.
func TestAProjectWithinItsBoundLosesNothing(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 10)
	entry := caches.entry(t, 'a', "go-build", "aa-d", 30*time.Hour)
	require.Empty(t, caches.bound(t).cacheEvictions)
	require.FileExists(t, entry)
}

// A project with a run executing throughout still gets back under its bound: the eviction goes on
// beside it, and an entry the run looks up (Go marks it) is no longer taken (B70).
func TestAProjectARunUsesIsBoundedAllTheSame(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 2)
	run := uuid.Must(uuid.NewV7())
	require.NoError(t, caches.executions.cacheUse.acquire(t.Context(), run, imageCacheKey(caches.project, strings.Repeat("a", 64))))
	t.Cleanup(func() { caches.executions.cacheUse.release(run) })
	entries := []string{
		caches.entry(t, 'a', "go-build", "aa-d", 30*time.Hour),
		caches.entry(t, 'a', "go-build", "bb-d", 20*time.Hour),
		caches.entry(t, 'a', "go-build", "cc-d", 10*time.Hour),
		caches.entry(t, 'a', "go-build", "dd-d", 5*time.Hour),
	}
	looked := entries[0]
	caches.housekeeping.beforeEviction = func(name string) {
		use := caches.executions.cacheUse
		use.mutex.Lock()
		_, claimed := use.removing[imageCacheKey(caches.project, strings.Repeat("a", 64))]
		use.mutex.Unlock()
		require.True(t, claimed, "the entry's image is claimed while it is looked at and removed: a starting run waits")
		if strings.HasSuffix(looked, filepath.FromSlash(name)) {
			require.NoError(t, os.Chtimes(looked, caches.now, caches.now)) // the run's build looks it up: Go marks it
		}
	}

	report := caches.bound(t)

	require.FileExists(t, looked, "looked up since the eviction chose it: it stays")
	require.NoFileExists(t, entries[1])
	require.NoFileExists(t, entries[2])
	require.FileExists(t, entries[3])
	require.Equal(t, 2, report.cacheEvictions[0].Files, "under its bound within the one run, beside the executing one")
}

// A run that starts while an entry of its image is evicted waits for that entry's claim.
func TestARunWaitsForTheEvictionOfAnEntry(t *testing.T) {
	t.Parallel()
	use := newImageCacheUse()
	key := imageCacheKey(uuid.Must(uuid.NewV7()), "x")
	release, claimed := use.claimEviction(key)
	require.True(t, claimed)
	acquired := make(chan error, 1)
	go func() { acquired <- use.acquire(context.WithoutCancel(t.Context()), uuid.Must(uuid.NewV7()), key) }()
	select {
	case err := <-acquired:
		t.Fatalf("the run took its caches during the eviction of an entry (%v)", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	require.NoError(t, <-acquired)
}
