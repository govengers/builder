// Package imagecache is the rule of a project's caches of one image (design B70) that the server's
// executor and an agent's both keep for the sandboxes they run: which image caches are in use,
// which expired, and the claim under which one is removed. The layout itself is model's
// (model.CacheDirectory).
package imagecache

import (
	"context"
	"strings"
	"sync"
	"time"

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
	users    map[uuid.UUID]use // the cache a user uses, since when
	counts   map[string]int    // the users per cache
	removing map[string]chan struct{}
	changes  map[string]uint64 // per cache and per project, the uses and claims that ended (state)
	now      func() time.Time
}

// use is a user's use of an image's caches and when it began.
type use struct {
	cache   string
	started time.Time
}

// New is an empty record of uses on the system's clock.
func New() *Uses {
	return &Uses{users: map[uuid.UUID]use{}, counts: map[string]int{}, removing: map[string]chan struct{}{}, changes: map[string]uint64{}, now: time.Now}
}

// SetClock sets the clock a use's start is read from (tests).
func (u *Uses) SetClock(now func() time.Time) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	u.now = now
}

// OldestUse answers when the oldest of the users of the cache now began, false for none.
func (u *Uses) OldestUse(cache string) (time.Time, bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	var oldest time.Time
	for _, use := range u.users {
		if use.cache == cache && (oldest.IsZero() || use.started.Before(oldest)) {
			oldest = use.started
		}
	}
	return oldest, !oldest.IsZero()
}

// Key names an image's caches of a project: the project and the directory's name
// (model.ImageCacheName).
func Key(project uuid.UUID, name string) string {
	return project.String() + "/" + name
}

// Acquire notes the user's use of the cache and its start, waiting while a sweep removes it or an
// eviction takes entries of it (or until ctx ends). A user uses one image's caches.
func (u *Uses) Acquire(ctx context.Context, user uuid.UUID, cache string) error {
	for {
		u.mutex.Lock()
		removed, removing := u.held(cache)
		if !removing {
			u.counts[cache]++
			u.users[user] = use{cache: cache, started: u.now()}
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
	use, used := u.users[user]
	if !used {
		return
	}
	delete(u.users, user)
	u.changes[use.cache]++
	project, _, _ := strings.Cut(use.cache, "/")
	u.changes[project]++
	if u.counts[use.cache]--; u.counts[use.cache] <= 0 {
		delete(u.counts, use.cache)
	}
}

// Uses says whether the user's use of a cache is noted.
func (u *Uses) Uses(user uuid.UUID) bool {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	_, used := u.users[user]
	return used
}

// Claimed says whether a removal or an eviction holds the cache.
func (u *Uses) Claimed(cache string) bool {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	_, removing := u.held(cache)
	return removing
}

// held answers the claim that holds the image's caches, its own or its project's (ClaimProject),
// under the lock.
func (u *Uses) held(cache string) (chan struct{}, bool) {
	if removed, removing := u.removing[cache]; removing {
		return removed, true
	}
	project, _, _ := strings.Cut(cache, "/")
	removed, removing := u.removing[project]
	return removed, removing
}

// ClaimEviction claims an image's caches while an entry of them is evicted: a user of that image
// that starts meanwhile waits for it, a user that executes goes on (Go marks what it looks up,
// which the eviction leaves). A removal that holds the caches keeps the eviction out.
func (u *Uses) ClaimEviction(cache string) (func(), bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	if _, removing := u.held(cache); removing {
		return nil, false
	}
	return u.hold(cache), true
}

// Claim claims the cache for its removal when no user has it, no other removal holds it and
// stillUnused, asked under the lock, says so; the answer ends the claim once the removal is done.
func (u *Uses) Claim(cache string, stillUnused func() bool) (func(), bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	if _, removing := u.held(cache); removing || u.counts[cache] > 0 || !stillUnused() {
		return nil, false
	}
	return u.hold(cache), true
}

// InUse says whether a user has the cache.
func (u *Uses) InUse(cache string) bool {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	return u.counts[cache] > 0
}

// Mounted says whether a user has a cache of the project, and with it the project's downloads.
func (u *Uses) Mounted(project uuid.UUID) bool {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	return u.mounted(project.String())
}

// mounted is Mounted under the lock.
func (u *Uses) mounted(project string) bool {
	for cache := range u.counts {
		if strings.HasPrefix(cache, project+"/") {
			return true
		}
	}
	return false
}

// ClaimProject claims all of a project's caches, its downloads among them, for their removal when
// no user has a cache of it and no removal holds it; a user that wants one meanwhile waits, as for
// Claim.
func (u *Uses) ClaimProject(project uuid.UUID) (func(), bool) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	name := project.String()
	own := func(cache string) bool { return cache == name || strings.HasPrefix(cache, name+"/") }
	for cache := range u.counts {
		if own(cache) {
			return nil, false
		}
	}
	for cache := range u.removing {
		if own(cache) {
			return nil, false
		}
	}
	return u.hold(name), true
}

// hold claims the cache under the lock and answers the claim's end.
func (u *Uses) hold(cache string) func() {
	removed := make(chan struct{})
	u.removing[cache] = removed
	return func() {
		u.mutex.Lock()
		defer u.mutex.Unlock()
		u.changes[cache]++
		delete(u.removing, cache)
		close(removed)
	}
}
