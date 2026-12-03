package authentication

import (
	"sync"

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
// sessions stay in the store and are refused here until they expire.
type revocations struct {
	mutex   sync.RWMutex
	revoked map[uuid.UUID]struct{}
	sockets Sockets
}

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
	a.revocations.mutex.Lock()
	if a.revocations.revoked == nil {
		a.revocations.revoked = map[uuid.UUID]struct{}{}
	}
	a.revocations.revoked[id] = struct{}{}
	a.revocations.mutex.Unlock()
	a.revalidate(id)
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
