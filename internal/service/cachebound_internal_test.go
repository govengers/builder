package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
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
	executions := &ExecutionService{caches: filepath.Join(data, cachesDirectory), cacheUse: imagecache.New()}
	project := uuid.Must(uuid.NewV7())
	now := time.Now().Truncate(time.Hour).Add(30 * time.Minute)
	caches := boundedCaches{
		images: filepath.Join(data, cachesDirectory, project.String(), model.ImageCachesDirName), executions: executions,
		project: project, now: now,
	}
	caches.block = caches.blockOf(t)
	caches.housekeeping = &HousekeepingService{executions: executions, now: func() time.Time { return now }, cacheBound: blocks * caches.block}
	executions.cacheUse.SetClock(func() time.Time { return now }) // a run noted now began at the housekeeping clock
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
	formerImage := caches.entry(t, 'z', "go-build", "zz-d", 30*time.Hour) // the image sorts last, is the oldest
	older := caches.entry(t, 'b', "golangci-lint", "yy-d", 20*time.Hour)
	// Within the image the names sort opposite to the times: an eviction in name order takes the
	// youngest of them first.
	var kept []string
	for index, age := range []time.Duration{10, 9, 8, 7, 6, 5, 4, 3} {
		kept = append(kept, caches.entry(t, 'b', "go-build", string(rune('x'-index))+"c-d", age*time.Hour))
	}
	recent := caches.entry(t, 'b', "go-build", "aa-d", time.Minute)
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
	require.Positive(t, eviction.Walked, "the walks are on the event")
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
	report := caches.bound(t)
	require.Len(t, report.cacheEvictions, 1, "measured, on the event")
	require.Zero(t, report.cacheEvictions[0].Files)
	require.FileExists(t, entry)
}

// A project with a run executing throughout still gets back under its bound: the eviction goes on
// beside it, and an entry the run looks up (Go marks it) is no longer taken (B70).
func TestAProjectARunUsesIsBoundedAllTheSame(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 2)
	run := uuid.Must(uuid.NewV7())
	require.NoError(t, caches.executions.cacheUse.Acquire(t.Context(), run, imagecache.Key(caches.project, strings.Repeat("a", 64))))
	t.Cleanup(func() { caches.executions.cacheUse.Release(run) })
	entries := []string{
		caches.entry(t, 'a', "go-build", "aa-d", 30*time.Hour),
		caches.entry(t, 'a', "go-build", "bb-d", 20*time.Hour),
		caches.entry(t, 'a', "go-build", "cc-d", 10*time.Hour),
		caches.entry(t, 'a', "go-build", "dd-d", 5*time.Hour),
	}
	looked := entries[0]
	caches.housekeeping.beforeEviction = func(name string) {
		claimed := caches.executions.cacheUse.Claimed(imagecache.Key(caches.project, strings.Repeat("a", 64)))
		require.True(t, claimed, "the entry's image is claimed while it is looked at and removed: a starting run waits")
		if strings.HasSuffix(looked, filepath.FromSlash(name)) {
			require.NoError(t, os.Chtimes(looked, caches.now, caches.now)) // the run's build looks it up: Go marks it
		}
	}

	report := caches.bound(t)

	require.FileExists(t, looked, "looked up since the eviction chose it: it stays")
	for _, entry := range entries[1:] {
		require.NoFileExists(t, entry, "the next oldest go in its place")
	}
	require.Equal(t, 3, report.cacheEvictions[0].Files, "under its bound within the one run, beside the executing one")
}

// A run that starts while an entry of its image is evicted waits for that entry's claim.
func TestARunWaitsForTheEvictionOfAnEntry(t *testing.T) {
	t.Parallel()
	use := imagecache.New()
	key := imagecache.Key(uuid.Must(uuid.NewV7()), "x")
	release, claimed := use.ClaimEviction(key)
	require.True(t, claimed)
	acquired := make(chan error, 1)
	go func() { acquired <- use.Acquire(context.WithoutCancel(t.Context()), uuid.Must(uuid.NewV7()), key) }()
	select {
	case err := <-acquired:
		t.Fatalf("the run took its caches during the eviction of an entry (%v)", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	require.NoError(t, <-acquired)
}

// A run that began before an entry was an hour old may have looked it up without Go marking it,
// and may read it still: the entry stays while that run uses the image; one an hour old before the
// run began goes (B70).
func TestAnEntryARunMayReadUnmarkedStays(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 1)
	run := uuid.Must(uuid.NewV7())
	caches.executions.cacheUse.SetClock(func() time.Time { return caches.now.Add(-2 * time.Hour) }) // the run began two hours ago
	require.NoError(t, caches.executions.cacheUse.Acquire(t.Context(), run, imagecache.Key(caches.project, strings.Repeat("a", 64))))
	t.Cleanup(func() { caches.executions.cacheUse.Release(run) })
	unmarked := caches.entry(t, 'a', "go-build", "aa-d", 150*time.Minute) // an hour old 30 min after the run began
	marked := caches.entry(t, 'a', "go-build", "bb-d", 4*time.Hour)       // an hour old an hour before it began
	other := caches.entry(t, 'b', "go-build", "cc-d", 150*time.Minute)    // another image: no run uses it

	caches.bound(t)

	require.FileExists(t, unmarked, "the run may have read it without marking it")
	require.NoFileExists(t, marked, "a lookup by the run would have marked it")
	require.NoFileExists(t, other)
}

// Between the passes a project measured far under its bound is not walked again for an hour; one
// near it, or measured longer ago, is (B70).
func TestAProjectFarUnderItsBoundIsWalkedHourly(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 10)
	for _, name := range []string{"aa-d", "bb-d"} {
		caches.entry(t, 'a', "go-build", name, 3*time.Hour)
	}
	root, err := os.OpenRoot(filepath.Dir(filepath.Dir(caches.images)))
	require.NoError(t, err)
	defer func() { _ = root.Close() }()
	bound := func() cacheEvictionReport {
		report := newPassReport()
		require.NoError(t, caches.housekeeping.boundProject(t.Context(), root, caches.project, report))
		require.Len(t, report.cacheEvictions, 1)
		return report.cacheEvictions[0]
	}

	require.False(t, bound().Skipped, "never measured: walked")
	require.True(t, bound().Skipped, "2 of 10 blocks a moment ago: skipped")
	later := caches.now.Add(cacheWalkAge)
	caches.housekeeping.now = func() time.Time { return later }
	require.False(t, bound().Skipped, "measured an hour ago: walked again")

	near := newBoundedCaches(t, 2)
	for _, name := range []string{"aa-d", "bb-d"} {
		near.entry(t, 'a', "go-build", name, time.Minute)
	}
	nearRoot, err := os.OpenRoot(filepath.Dir(filepath.Dir(near.images)))
	require.NoError(t, err)
	defer func() { _ = nearRoot.Close() }()
	for range 2 {
		report := newPassReport()
		require.NoError(t, near.housekeeping.boundProject(t.Context(), nearRoot, near.project, report))
		require.False(t, report.cacheEvictions[0].Skipped, "at its bound: walked every time")
	}
}

// Within the hour the eviction stops in, the oldest go first, whatever their names (B70).
func TestWithinAnHourTheOldestEntriesGoFirst(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 5)
	// Six blocks against a bound of 5: down to 4.5, so two go, two of the three of one hour.
	oldest := caches.entry(t, 'a', "go-build", "zz-d", 10*time.Hour+25*time.Minute)
	middle := caches.entry(t, 'a', "go-build", "yy-d", 10*time.Hour+15*time.Minute)
	youngest := caches.entry(t, 'a', "go-build", "xx-d", 10*time.Hour+5*time.Minute)
	caches.entry(t, 'a', "go-build", "aa-d", 2*time.Hour)
	caches.entry(t, 'a', "go-build", "bb-d", time.Hour+10*time.Minute)
	caches.entry(t, 'a', "go-build", "cc-d", time.Minute)

	caches.bound(t)

	require.NoFileExists(t, oldest)
	require.NoFileExists(t, middle)
	require.FileExists(t, youngest, "the youngest of its hour stays, though its name sorts first")
}

// With two runs of an image, the older one's start decides: an entry the older run may read
// unmarked stays, though the younger began after it was an hour old (B70).
func TestTheOldestOfTheRunsOfAnImageDecides(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 1)
	key := imagecache.Key(caches.project, strings.Repeat("a", 64))
	for index, began := range []time.Duration{3 * time.Hour, 10 * time.Minute} {
		run := uuid.Must(uuid.NewV7())
		started := caches.now.Add(-began)
		caches.executions.cacheUse.SetClock(func() time.Time { return started })
		require.NoError(t, caches.executions.cacheUse.Acquire(t.Context(), run, key), index)
		t.Cleanup(func() { caches.executions.cacheUse.Release(run) })
	}
	oldest, used := caches.executions.cacheUse.OldestUse(key)
	require.True(t, used)
	require.Equal(t, caches.now.Add(-3*time.Hour), oldest, "the older run's start")
	kept := caches.entry(t, 'a', "go-build", "aa-d", 150*time.Minute) // an hour old after the older run began
	gone := caches.entry(t, 'a', "go-build", "bb-d", 5*time.Hour)

	caches.bound(t)

	require.FileExists(t, kept, "the older run may read it unmarked")
	require.NoFileExists(t, gone)
}

// The size noted after an eviction is what is left: the walk's skip decides on it (B70).
func TestTheSizeAfterAnEvictionIsNoted(t *testing.T) {
	t.Parallel()
	caches := newBoundedCaches(t, 10)
	for index := range 12 {
		caches.entry(t, 'a', "go-build", string(rune('a'+index))+"a-d", time.Duration(20-index)*time.Hour)
	}
	report := caches.bound(t)
	caches.housekeeping.cacheSizesMutex.Lock()
	defer caches.housekeeping.cacheSizesMutex.Unlock()
	noted := caches.housekeeping.cacheSizes[caches.project]
	require.Equal(t, report.cacheEvictions[0].BytesBefore-report.cacheEvictions[0].Bytes, noted.bytes, "the size left after the eviction")
	require.Equal(t, caches.now, noted.measured)
}
