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
	executions := &ExecutionService{caches: filepath.Join(data, cachesDirectory), cacheUse: newImageCacheUse()}
	caches := imageCaches{
		data: data, executions: executions, housekeeping: &HousekeepingService{executions: executions, now: time.Now},
		run: &model.Run{ID: uuid.Must(uuid.NewV7()), ProjectID: uuid.Must(uuid.NewV7())}, oldDigest: "sha256:" + strings.Repeat("0", 64),
	}
	images := filepath.Join(data, cachesDirectory, caches.run.ProjectID.String(), imageCachesDirectory)
	for digest, age := range map[string]time.Duration{caches.oldDigest: 10 * 24 * time.Hour, "sha256:" + strings.Repeat("1", 64): time.Hour} {
		directory := filepath.Join(images, imageCacheName(digest))
		require.NoError(t, os.MkdirAll(filepath.Join(directory, "go-build"), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(directory, "go-build", "entry"), []byte("x"), 0o600))
		used := time.Now().Add(-age)
		require.NoError(t, os.Chtimes(directory, used, used))
	}
	caches.old = filepath.Join(images, imageCacheName(caches.oldDigest))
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
	require.NoError(t, caches.executions.cacheUse.acquire(t.Context(), caches.run.ID, caches.run.ProjectID, imageCacheKey(caches.run.ProjectID, filepath.Base(caches.old))))
	caches.sweep(t, nil)
	require.DirExists(t, caches.old, "in use")

	caches.executions.cacheUse.release(caches.run.ID)
	caches.sweep(t, nil)
	require.NoDirExists(t, caches.old, "its sandbox gone, it goes")
}

// A run that wants an image's caches while the pass moves them away waits for the removal and
// gets fresh ones: its mount source exists, and the pass does not take them again while it runs
// (B70).
func TestARunThatStartsDuringItsCachesRemovalGetsFreshOnes(t *testing.T) {
	t.Parallel()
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
			case <-started:
				t.Error("the run took the caches while the pass removed them")
			case <-time.After(200 * time.Millisecond):
			}
		}
	})
	require.Len(t, report.cacheRemovals, 1, "the pass removed what it had claimed")
	run := <-started
	require.NoError(t, run.err)
	for _, cache := range run.caches {
		require.DirExists(t, cache.Path, "the mount source of %s exists", cache.Name)
	}
	require.NoFileExists(t, filepath.Join(caches.old, "go-build", "entry"), "fresh caches")

	old := time.Now().Add(-10 * 24 * time.Hour)
	require.NoError(t, os.Chtimes(caches.old, old, old))
	caches.sweep(t, nil)
	require.DirExists(t, caches.old, "in use by the run")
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
	expired := time.Now().Add(-imageCacheLife)
	require.True(t, stillUnused(images, filepath.Base(caches.old), inspected, expired))
	now := time.Now()
	require.NoError(t, os.Chtimes(caches.old, now, now))
	require.False(t, stillUnused(images, filepath.Base(caches.old), inspected, expired), "used since")
}
