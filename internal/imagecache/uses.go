// Package imagecache is the rule of a project's caches of one image (design B70) that the server's
// executor and an agent's both keep for the sandboxes they run: which image caches are in use,
// which expired, and the claim under which one is removed. The layout itself is model's
// (model.CacheDirectory).
package imagecache

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

// Uses is which image caches an executor's sandboxes use, shared by the executor and the sweep
// that removes expired ones, which run in one process: a user (a run, a sandbox) uses its image's
// caches from their creation until its sandbox is removed, and the sweep removes no cache in use.
// A removal claims its cache under the same lock after it checked again that no user has it and
// that it is still unused by its time; a user that wants a cache being removed waits for the
// removal and gets a fresh one. So neither a user that starts between the sweep's decision and its
// move nor a step of the clock takes a cache from under a sandbox.
type Uses struct {
	mutex    sync.Mutex
	users    map[uuid.UUID]string // the cache a user uses
	counts   map[string]int       // the users per cache
	removing map[string]chan struct{}
}

// New is an empty record of uses.
func New() *Uses {
	return &Uses{users: map[uuid.UUID]string{}, counts: map[string]int{}, removing: map[string]chan struct{}{}}
}

// Key names an image's caches of a project: the project and the directory's name
// (model.ImageCacheName).
func Key(project uuid.UUID, name string) string {
	return project.String() + "/" + name
}

// Acquire notes the user's use of the cache, waiting while a sweep removes it (or until ctx ends).
// A user uses one image's caches.
func (u *Uses) Acquire(ctx context.Context, user uuid.UUID, cache string) error {
	for {
		u.mutex.Lock()
		removed, removing := u.removing[cache]
		if !removing {
			u.counts[cache]++
			u.users[user] = cache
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

// Release ends the user's use of its image's caches, if it noted one.
func (u *Uses) Release(user uuid.UUID) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	cache, used := u.users[user]
	if !used {
		return
	}
	delete(u.users, user)
	if u.counts[cache]--; u.counts[cache] <= 0 {
		delete(u.counts, cache)
	}
}

// Uses says whether the user's use of a cache is noted.
func (u *Uses) Uses(user uuid.UUID) bool {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	_, used := u.users[user]
	return used
}

// Claim claims the cache for its removal when no user has it, no other removal holds it and
// stillUnused, asked under the lock, says so; the answer ends the claim once the removal is done.
func (u *Uses) Claim(cache string, stillUnused func() bool) (func(), bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	if _, removing := u.removing[cache]; removing || u.counts[cache] > 0 || !stillUnused() {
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
