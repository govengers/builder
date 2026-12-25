package service

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
)

// imageCaches is a data directory with one project whose caches of two images exist: old's,
// unused for ten days, and the newest's, used an hour ago; it answers the services of one process
// over it and old's directory.
type imageCaches struct {
	data         string
	executions   *ExecutionService
	housekeeping *HousekeepingService
	run          *model.Run
	old          string
	oldDigest    string
}

func newImageCaches(t *testing.T) imageCaches {
	t.Helper()
	data := t.TempDir()
	executions := &ExecutionService{caches: filepath.Join(data, cachesDirectory), cacheUse: imagecache.New()}
	caches := imageCaches{
		data: data, executions: executions, housekeeping: &HousekeepingService{executions: executions, now: time.Now},
		run: &model.Run{ID: uuid.Must(uuid.NewV7()), ProjectID: uuid.Must(uuid.NewV7())}, oldDigest: "sha256:" + strings.Repeat("0", 64),
	}
	images := filepath.Join(data, cachesDirectory, caches.run.ProjectID.String(), model.ImageCachesDirName)
	for digest, age := range map[string]time.Duration{caches.oldDigest: 10 * 24 * time.Hour, "sha256:" + strings.Repeat("1", 64): time.Hour} {
		directory := filepath.Join(images, model.ImageCacheName(digest))
		require.NoError(t, os.MkdirAll(filepath.Join(directory, "go-build"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(directory, "go-build", "entry"), []byte("x"), 0o600))
		used := time.Now().Add(-age)
		require.NoError(t, os.Chtimes(directory, used, used))
	}
	caches.old = filepath.Join(images, model.ImageCacheName(caches.oldDigest))
	return caches
}

// sweep runs the pass's sweep of the project's image caches with beforeMove as the remover's seam.
func (c imageCaches) sweep(t *testing.T, beforeMove func(path string)) *passReport {
	t.Helper()
	removing := passRemover(t, c.data, beforeMove)
	caches, err := os.OpenRoot(filepath.Join(c.data, cachesDirectory))
	require.NoError(t, err)
	defer func() { _ = caches.Close() }()
	report := newPassReport()
	require.NoError(t, c.housekeeping.sweepImageCaches(t.Context(), removing, caches, c.run.ProjectID, report))
	return report
}

// A cache a run uses is never removed, however long ago its time says it was used: a clock step
// cannot take it either (B70).
func TestAnImageCacheInUseIsNeverRemoved(t *testing.T) {
	t.Parallel()
	caches := newImageCaches(t)
	require.NoError(t, caches.executions.cacheUse.Acquire(t.Context(), caches.run.ID, imagecache.Key(caches.run.ProjectID, filepath.Base(caches.old))))
	caches.sweep(t, nil)
	require.DirExists(t, caches.old, "in use")

	caches.executions.cacheUse.Release(caches.run.ID)
	caches.sweep(t, nil)
	require.NoDirExists(t, caches.old, "its sandbox gone, it goes")
}

// A run that wants an image's caches while the pass moves them away waits for the removal and
// gets fresh ones: its mount source exists, and the pass does not take them again while it runs
// (B70).
func TestARunThatStartsDuringItsCachesRemovalGetsFreshOnes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		caches := newImageCaches(t)
		type ensured struct {
			caches []model.Cache
			err    error
		}
		started := make(chan ensured, 1)
		report := caches.sweep(t, func(path string) {
			if strings.HasSuffix(path, filepath.Base(caches.old)) {
				go func() {
					made, err := caches.executions.ensureCaches(context.WithoutCancel(t.Context()), caches.run, caches.oldDigest)
					started <- ensured{made, err}
				}()
				select {
				case early := <-started:
					t.Error("the run took the caches while the pass removed them")
					started <- early // the test's end still reads it
				case <-time.After(time.Hour): // the bubble's: it passes once the run waits
				}
			}
		})
		require.Len(t, report.cacheRemovals, 1, "the pass removed what it had claimed")
		var run ensured
		select {
		case run = <-started:
		case <-time.After(10 * time.Second):
			t.Fatal("the run never got its caches after the removal")
		}
		require.NoError(t, run.err)
		for _, cache := range run.caches {
			require.DirExists(t, cache.Path, "the mount source of %s exists", cache.Name)
		}
		require.NoFileExists(t, filepath.Join(caches.old, "go-build", "entry"), "fresh caches")

		old := time.Now().Add(-10 * 24 * time.Hour)
		require.NoError(t, os.Chtimes(caches.old, old, old))
		caches.sweep(t, nil)
		require.DirExists(t, caches.old, "in use by the run")
	})
}

// The pass looks at a cache again before it claims it: one used since its decision stays.
func TestAnImageCacheUsedSinceTheDecisionIsNoLongerUnused(t *testing.T) {
	t.Parallel()
	caches := newImageCaches(t)
	images, err := os.OpenRoot(filepath.Dir(caches.old))
	require.NoError(t, err)
	defer func() { _ = images.Close() }()
	inspected, err := images.Lstat(filepath.Base(caches.old))
	require.NoError(t, err)
	decided := time.Now()
	require.True(t, imagecache.StillUnused(images, filepath.Base(caches.old), inspected, decided))
	require.NoError(t, os.Chtimes(caches.old, decided, decided))
	require.False(t, imagecache.StillUnused(images, filepath.Base(caches.old), inspected, decided), "used since")
}

// A run that uses an image's caches since the pass's decision keeps them: the claim looks again,
// under the lock, and finds them used (B70).
func TestAnImageCacheUsedSinceThePassDecidedStays(t *testing.T) {
	t.Parallel()
	caches := newImageCaches(t)
	decided := false
	caches.housekeeping.now = func() time.Time {
		if !decided { // the pass decided on its listing; a run uses the cache and is done again
			decided = true
			now := time.Now()
			require.NoError(t, os.Chtimes(caches.old, now, now))
		}
		return time.Now()
	}
	report := caches.sweep(t, nil)
	require.DirExists(t, caches.old, "used since the decision")
	require.Empty(t, report.cacheRemovals)
}

// A removal that panics ends its claim all the same: a run of that image is not kept waiting.
func TestARemovalThatPanicsEndsItsClaim(t *testing.T) {
	t.Parallel()
	caches := newImageCaches(t)
	func() {
		defer func() { require.NotNil(t, recover(), "the removal panicked") }()
		caches.sweep(t, func(string) { panic("the trash broke") })
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, caches.executions.cacheUse.Acquire(ctx, caches.run.ID, imagecache.Key(caches.run.ProjectID, filepath.Base(caches.old))),
		"no claim left behind")
}

// The claim ends once the cache is in the trash, before the trash is emptied of it.
func TestARemovalCallsMovedOnceTheEntryIsInTheTrash(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	entry := filepath.Join(data, "cache", "entry")
	require.NoError(t, os.MkdirAll(filepath.Join(entry, "go-build"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(entry, "go-build", "file"), []byte("x"), 0o600))
	inspected, err := os.Lstat(entry)
	require.NoError(t, err)
	removing := passRemover(t, data, nil)
	moved := false
	_, err = removing.discardThen(t.Context(), "cache/entry", inspected, func() {
		moved = true
		require.NoDirExists(t, entry, "moved away")
		pending, err := filepath.Glob(filepath.Join(data, trashDirectory, "pending-*"))
		require.NoError(t, err)
		require.Len(t, pending, 1, "still in the trash, not emptied yet")
	})
	require.NoError(t, err)
	require.True(t, moved)
}

// A claimed cache's claim ends once the directory is in the trash, before the trash is emptied of
// it: a run waiting for the cache makes a fresh one while gigabytes are deleted (B70).
func TestAClaimedCachesClaimEndsAtItsMove(t *testing.T) {
	t.Parallel()
	caches := newImageCaches(t)
	information, err := os.Lstat(caches.old)
	require.NoError(t, err)
	removing := passRemover(t, caches.data, nil)
	ended := 0
	report := newPassReport()
	caches.housekeeping.discardClaimed(t.Context(), removing, report, func() {
		ended++
		require.NoDirExists(t, caches.old, "moved away")
		pending, err := filepath.Glob(filepath.Join(caches.data, trashDirectory, "pending-*"))
		require.NoError(t, err)
		require.Len(t, pending, 1, "still in the trash: the claim ends before the trash is emptied")
	}, projectCache{project: caches.run.ProjectID, name: model.ImageCachesDirName + "/" + filepath.Base(caches.old), information: information})
	require.Equal(t, 1, ended, "the claim ends once")
	require.Len(t, report.cacheRemovals, 1)
}
