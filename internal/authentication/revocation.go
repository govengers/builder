package authentication

import (
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/livewire"

	"github.com/govengers/builder/internal/actor"
)

// Sockets re-validates the open sockets of one owner at once: the livewire engine.
type Sockets interface {
	RevalidateOwner(key string)
}

// revocations pushes the end of an identity to where it is still in use (design B1): the keys
// revoked in this process, which every request, socket and session is checked against from that
// moment, and the engine, whose sockets of the identity re-validate at once and close with 4401.
// govengers/auth cannot end the sessions of one identity (docs/dependencies.md): a revoked key's
// sessions stay in the store and are refused here until they expire. A mark lives as long as a
// session of the key can (markLifetime), then a deadline retires it: the marks do not pile up.
type revocations struct {
	mutex   sync.RWMutex
	revoked map[uuid.UUID]time.Time // the key and when its mark retires
	sockets Sockets
	// lifetime is how long a mark lives; markLifetime outside tests.
	lifetime time.Duration
}

// markLifetime outlives every session a revoked key can still have: one started before the mark
// (a sign-in that raced the revocation's commit included) expires maximumSessionAge after its
// start; the minute covers the clocks of the store and of this timer.
const markLifetime = maximumSessionAge + time.Minute

// AttachSockets names the engine whose sockets a revocation or a sign-out re-validates; main
// calls it once the engine exists, before anything serves.
func (a *Authentication) AttachSockets(sockets Sockets) {
	a.revocations.mutex.Lock()
	defer a.revocations.mutex.Unlock()
	a.revocations.sockets = sockets
}

// KeyRevoked takes the revocation of a key, committed: from now on the key and every session it
// signed in are refused, and its open sockets close. The server learns of it after the commit
// of revokeKey (server.NewObserver); in version 1 one process serves every request (B50).
func (a *Authentication) KeyRevoked(id uuid.UUID) {
	lifetime := a.revocations.lifetime
	if lifetime == 0 {
		lifetime = markLifetime
	}
	retires := time.Now().Add(lifetime)
	a.revocations.mutex.Lock()
	if a.revocations.revoked == nil {
		a.revocations.revoked = map[uuid.UUID]time.Time{}
	}
	a.revocations.revoked[id] = retires
	a.revocations.mutex.Unlock()
	// a deadline, not a sweep (B1); a later mark of the same key keeps its own deadline
	time.AfterFunc(lifetime, func() { a.retire(id, retires) })
	a.revalidate(id)
}

// retire drops the key's mark set to retire at retires; a newer mark stays.
func (a *Authentication) retire(id uuid.UUID, retires time.Time) {
	a.revocations.mutex.Lock()
	defer a.revocations.mutex.Unlock()
	if a.revocations.revoked[id].Equal(retires) {
		delete(a.revocations.revoked, id)
	}
}

// marks is how many keys are marked revoked now.
func (a *Authentication) marks() int {
	a.revocations.mutex.RLock()
	defer a.revocations.mutex.RUnlock()
	return len(a.revocations.revoked)
}

// isRevoked says whether the key of the identity was revoked in this process.
func (a *Authentication) isRevoked(identity *auth.Identity) bool {
	if identity == nil {
		return false
	}
	a.revocations.mutex.RLock()
	defer a.revocations.mutex.RUnlock()
	_, revoked := a.revocations.revoked[identity.UserID]
	return revoked
}

// revalidate asks the open sockets of the key's identity, by key or by any of its sessions, who
// they are now.
func (a *Authentication) revalidate(id uuid.UUID) {
	a.revocations.mutex.RLock()
	sockets := a.revocations.sockets
	a.revocations.mutex.RUnlock()
	if sockets != nil {
		sockets.RevalidateOwner(livewire.OwnerKey(&auth.Identity{Provider: actor.ProviderAPIKey, Subject: id.String()}))
	}
}
