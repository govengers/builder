package service

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// imageCacheUse is which image caches the executor's sandboxes use (B70), shared by the executor
// and housekeeping, which run in one process: a run uses its image's caches from their creation
// (ensureCaches) until its sandbox is removed, and housekeeping removes no cache in use. A removal
// claims its cache under the same lock after it checked again that no run uses it and that it is
// still unused by its time; a run that wants a cache being removed waits for the removal and gets
// a fresh one. So neither a run that starts between the pass's decision and its move nor a step of
// the clock takes a cache from under a sandbox.
type imageCacheUse struct {
	mutex    sync.Mutex
	runs     map[uuid.UUID]string // the cache a run uses
	users    map[string]int       // the runs per cache
	removing map[string]chan struct{}
}

func newImageCacheUse() *imageCacheUse {
	return &imageCacheUse{runs: map[uuid.UUID]string{}, users: map[string]int{}, removing: map[string]chan struct{}{}}
}

// imageCacheKey names an image's caches of a project: the project and the directory's name.
func imageCacheKey(project uuid.UUID, name string) string {
	return project.String() + "/" + name
}

// acquire notes the run's use of the project's cache, waiting while housekeeping removes it or
// evicts from the project's caches (or until ctx ends). A run uses one image's caches.
func (u *imageCacheUse) acquire(ctx context.Context, run uuid.UUID, cache string) error {
	for {
		u.mutex.Lock()
		removed, removing := u.removing[cache]
		if !removing {
			u.users[cache]++
			u.runs[run] = cache
			u.mutex.Unlock()
			return nil
		}
		u.mutex.Unlock()
		select {
		case <-removed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// release ends the run's use of its image's caches, if it noted one.
func (u *imageCacheUse) release(run uuid.UUID) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	cache, used := u.runs[run]
	if !used {
		return
	}
	delete(u.runs, run)
	if u.users[cache]--; u.users[cache] <= 0 {
		delete(u.users, cache)
	}
}

// claimEviction claims an image's caches while an entry of them is evicted: a run of that image
// that starts meanwhile waits for it, a run that executes goes on (Go marks what it looks up,
// which the eviction leaves). A removal that holds the caches keeps the eviction out.
func (u *imageCacheUse) claimEviction(cache string) (func(), bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	if _, removing := u.removing[cache]; removing {
		return nil, false
	}
	removed := make(chan struct{})
	u.removing[cache] = removed
	return func() {
		u.mutex.Lock()
		defer u.mutex.Unlock()
		delete(u.removing, cache)
		close(removed)
	}, true
}

// claim claims the cache for its removal when no run uses it, no other removal holds it and
// stillUnused, asked under the lock, says so; the answer ends the claim once the removal is done.
func (u *imageCacheUse) claim(cache string, stillUnused func() bool) (func(), bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	if _, removing := u.removing[cache]; removing || u.users[cache] > 0 || !stillUnused() {
		return nil, false
	}
	removed := make(chan struct{})
	u.removing[cache] = removed
	return func() {
		u.mutex.Lock()
		defer u.mutex.Unlock()
		delete(u.removing, cache)
		close(removed)
	}, true
}
