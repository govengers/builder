package execute

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
)

// CacheSweepInterval is how often the agent sweeps its caches (SweepCachesEvery); the first sweep
// is one interval after its start, long after the start removed an earlier process's sandboxes,
// whose uses the record does not hold. A leftover container the start could not remove keeps
// mounting its image's caches unrecorded, which matters only once they are 2 days unused and the
// project used another image since: the removal retries with backoff long before that.
const CacheSweepInterval = time.Hour

// removingPrefix names a cache directory moved aside for its removal: no sandbox mounts it, and a
// sweep removes what an interrupted one left.
const removingPrefix = ".removing-"

// SweepCachesEvery sweeps the agent's caches every interval until ctx ends; a failed sweep is said
// on its wide event and stops nothing.
func (e *Executor) SweepCachesEvery(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_, _ = e.SweepCaches(ctx, time.Now()) // said on its event; the next sweep tries again
		}
	}
}

// SweepCaches removes the caches of images the agent's sandboxes left, as the server's housekeeping
// removes its own (B70, B90): below <data>/cache/<project>/images/, each image's caches last used
// more than imagecache.Life before now (the start of the newest sandbox that mounted them), but the
// project's newest, and never while a sandbox mounts them (claimed under the executor's record of
// uses, after a second look); and a project's go-build and golangci-lint of an agent before the
// caches were the image's, which nothing mounts. It answers how many directories it removed.
func (e *Executor) SweepCaches(ctx context.Context, now time.Time) (int, error) {
	we := wideevent.Begin(e.options.Emitter, "execute.cache_sweep")
	removed, err := e.sweepCaches(ctx, now)
	we.Int("execute.cache_sweep.removed", removed)
	if err != nil {
		we.Bool("degraded", true).Failure(err)
	} else {
		we.Success()
	}
	we.Emit()
	return removed, err
}

func (e *Executor) sweepCaches(ctx context.Context, now time.Time) (int, error) {
	caches, err := os.OpenRoot(e.cachesDirectory())
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = caches.Close() }() // a directory handle
	entries, err := fs.ReadDir(caches.FS(), ".")
	if err != nil {
		return 0, err
	}
	removed := 0
	failures := []error{e.removeAside(ctx, e.cachesDirectory())} // each project's own go with its sweep
	for _, entry := range entries {
		project, err := uuid.Parse(entry.Name())
		if err != nil || !entry.IsDir() {
			continue
		}
		count, err := e.sweepProject(ctx, project, now)
		removed += count
		if err != nil {
			failures = append(failures, fmt.Errorf("the caches of project %s: %w", project, err))
		}
		if ctx.Err() != nil {
			break
		}
	}
	return removed, errors.Join(append(failures, ctx.Err())...)
}

// sweepProject sweeps one project's caches: what an agent before the split kept per project, then
// its images' caches.
func (e *Executor) sweepProject(ctx context.Context, project uuid.UUID, now time.Time) (int, error) {
	directory := filepath.Join(e.cachesDirectory(), project.String())
	removed, err := e.sweepLegacy(ctx, directory)
	if ctx.Err() != nil {
		return removed, errors.Join(err, ctx.Err())
	}
	images, imagesErr := e.sweepImages(ctx, project, filepath.Join(directory, model.ImageCachesDirName), now)
	return removed + images, errors.Join(err, imagesErr)
}

// sweepLegacy removes a project's per-image caches an agent before the split kept per project,
// which nothing mounts, and what an interrupted sweep moved aside there.
func (e *Executor) sweepLegacy(ctx context.Context, directory string) (int, error) {
	removed := 0
	var failures []error
	for _, cache := range model.SandboxCaches {
		if ctx.Err() != nil {
			return removed, errors.Join(append(failures, ctx.Err())...) // a stop waits for one removal at most
		}
		if !cache.PerImage {
			continue
		}
		if _, err := os.Lstat(filepath.Join(directory, cache.Name)); err == nil {
			if err := e.discard(directory, cache.Name, func() {}); err != nil {
				failures = append(failures, err)
			} else {
				removed++
			}
		}
	}
	return removed, errors.Join(append(failures, e.removeAside(ctx, directory))...)
}

// sweepImages removes the expired image caches of one project's images directory.
func (e *Executor) sweepImages(ctx context.Context, project uuid.UUID, imagesDirectory string, now time.Time) (int, error) {
	images, err := os.OpenRoot(imagesDirectory)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = images.Close() }() // a directory handle
	failures := []error{e.removeAside(ctx, imagesDirectory)}
	expired, err := imagecache.Expired(ctx, images, now)
	if err != nil {
		return 0, errors.Join(append(failures, err)...)
	}
	removed := 0
	for name, information := range expired {
		if ctx.Err() != nil {
			return removed, errors.Join(append(failures, ctx.Err())...) // a stop waits for one removal at most
		}
		done, claimed := e.cacheUses.Claim(imagecache.Key(project, name), func() bool {
			return imagecache.StillUnused(images, name, information, now)
		})
		if !claimed {
			continue // in use, or used since the decision
		}
		if err := e.discard(imagesDirectory, name, done); err != nil {
			failures = append(failures, err)
			continue
		}
		removed++
	}
	return removed, errors.Join(failures...)
}

// discard moves a cache directory of parent aside, then calls moved (a sandbox that wants it again
// makes a fresh one from then on) and removes it, whatever a job left in it (removeTree); moved is
// called on every way out.
func (e *Executor) discard(parent, name string, moved func()) error {
	aside := asidePath(parent, name)
	e.discarding.Store(aside, true) // before it is there: another task's removeAside leaves it to this one
	defer e.discarding.Delete(aside)
	err := os.Rename(filepath.Join(parent, name), aside)
	moved()
	if err != nil {
		return err
	}
	return removeTree(aside)
}

// asidePath is a fresh path of parent's entry name, moved aside.
func asidePath(parent, name string) string {
	return filepath.Join(parent, removingPrefix+name+"-"+uuid.NewString())
}

// removeAside removes what an interrupted removal moved aside in directory, until ctx ends; one under
// way is its own task's.
func (e *Executor) removeAside(ctx context.Context, directory string) error {
	entries, err := os.ReadDir(directory)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // another task took the whole directory
	}
	if err != nil {
		return err
	}
	var failures []error
	for _, entry := range entries {
		aside := filepath.Join(directory, entry.Name())
		if !strings.HasPrefix(entry.Name(), removingPrefix) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if _, underWay := e.discarding.LoadOrStore(aside, true); underWay {
			continue
		}
		failures = append(failures, removeTree(aside))
		e.discarding.Delete(aside)
	}
	return errors.Join(failures...)
}

// CacheBoundInterval is how often the agent bounds its image caches (BoundCachesEvery), as the
// server's housekeeping job does for its own (B70, B90).
const CacheBoundInterval = 15 * time.Minute

// cacheBoundTimeout bounds one BoundCaches, so a slow disk never holds the next one back for long.
const cacheBoundTimeout = 10 * time.Minute

// BoundCachesEvery bounds the agent's image caches every interval until ctx ends; a failed bound
// is said on its wide event and stops nothing.
func (e *Executor) BoundCachesEvery(ctx context.Context, interval time.Duration) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_, _ = e.BoundCaches(ctx, time.Now()) // said on its event; the next bound tries again
		}
	}
}

// BoundCaches bounds every project's image caches below <data>/cache/ to the agent's
// CACHE_PROJECT_MAXIMUM_GIBIBYTES by the server's rule (imagecache.Bound, B70): the oldest entries
// untouched for an hour go, oldest first across the project's images, down to 90 % of the bound,
// under the executor's record of uses, so an entry stays while it is younger than an hour before
// the start of every sandbox that mounts its image. A project measured far under the bound within
// the last hour is not walked. What it evicted is on its wide event.
func (e *Executor) BoundCaches(ctx context.Context, now time.Time) ([]imagecache.Eviction, error) {
	we := wideevent.Begin(e.options.Emitter, "execute.cache_bound")
	ctx, cancel := context.WithTimeout(ctx, cacheBoundTimeout)
	defer cancel()
	evictions, err := e.boundCaches(ctx, now)
	we.Set("execute.cache_bound.evictions", imagecache.EvictionFields(evictions))
	if err != nil {
		we.Bool("degraded", true).Failure(err)
	} else {
		we.Success()
	}
	we.Emit()
	return evictions, err
}

func (e *Executor) boundCaches(ctx context.Context, now time.Time) ([]imagecache.Eviction, error) {
	entries, err := os.ReadDir(e.cachesDirectory())
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	bound := imagecache.Bound{Bytes: e.cacheBound, Uses: e.cacheUses, Sizes: &e.cacheSizes}
	var evictions []imagecache.Eviction
	var failures []error
	for _, entry := range entries {
		project, err := uuid.Parse(entry.Name())
		if err != nil || !entry.IsDir() {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		if e.cacheSizes.FarUnder(project, e.cacheBound, now) {
			evictions = append(evictions, imagecache.Eviction{Project: project.String(), Skipped: true})
			continue
		}
		images, err := os.OpenRoot(filepath.Join(e.cachesDirectory(), project.String(), model.ImageCachesDirName))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("the image caches of project %s: %w", project, err))
			continue
		}
		eviction, err := bound.Evict(ctx, images, project, now)
		_ = images.Close() // a directory handle
		evictions = append(evictions, eviction)
		if err != nil {
			failures = append(failures, fmt.Errorf("the image caches of project %s: %w", project, err))
		}
	}
	return evictions, errors.Join(append(failures, ctx.Err())...)
}
