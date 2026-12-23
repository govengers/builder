package authentication

import (
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/livewire"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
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
// session of the key can (markLifetime), then its one timer retires it: the marks do not pile up.
type revocations struct {
	mutex   sync.RWMutex
	revoked map[uuid.UUID]struct{}
	sockets Sockets
	// withdrawn are the people the provider gave no role at their latest sign-in (B159): refused
	// like the revoked, each until its timer ends or a sign-in with a role takes the mark away.
	withdrawn map[uuid.UUID]*time.Timer
	// roles is the role each person last signed in with in this process: a session that holds
	// another one is refused. One entry per person, kept: the sessions end with the process too.
	roles map[uuid.UUID]model.Role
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
	a.mark(id)
	a.revalidate(id)
	a.endStreams(func(stream *heldStream) bool { return stream.key == id })
}

// withdraw refuses the sessions, sockets and log streams of a person the provider gives no role
// any more (B159) and ends them at once, without revoking the row: restore takes it back.
func (a *Authentication) withdraw(id uuid.UUID) {
	a.revocations.mutex.Lock()
	if former := a.revocations.withdrawn[id]; former != nil {
		former.Stop()
	}
	if a.revocations.withdrawn == nil {
		a.revocations.withdrawn = map[uuid.UUID]*time.Timer{}
	}
	var timer *time.Timer
	timer = time.AfterFunc(a.markLifetime(), func() {
		a.revocations.mutex.Lock()
		defer a.revocations.mutex.Unlock()
		if a.revocations.withdrawn[id] == timer { // not a later withdrawal's
			delete(a.revocations.withdrawn, id)
		}
	})
	a.revocations.withdrawn[id] = timer
	a.revocations.mutex.Unlock()
	a.revalidate(id)
	a.endStreams(func(stream *heldStream) bool { return stream.key == id })
}

// noteSignIn keeps the role the person signed in with and takes a withdrawal back, in one step,
// so that no session of a former role is good in between. A role that changed ends the person's
// log streams at once.
func (a *Authentication) noteSignIn(id uuid.UUID, role model.Role) {
	a.revocations.mutex.Lock()
	former, noted := a.revocations.roles[id]
	if a.revocations.roles == nil {
		a.revocations.roles = map[uuid.UUID]model.Role{}
	}
	a.revocations.roles[id] = role
	if timer := a.revocations.withdrawn[id]; timer != nil {
		timer.Stop()
		delete(a.revocations.withdrawn, id)
	}
	a.revocations.mutex.Unlock()
	if noted && former != role {
		a.endStreams(func(stream *heldStream) bool { return stream.key == id })
	}
}

// refuses says whether the identity may not be used: its key revoked or its person withdrawn
// (isRevoked), or a session holding another role than the person last signed in with (B159).
func (a *Authentication) refuses(identity *auth.Identity) bool {
	if a.isRevoked(identity) {
		return true
	}
	if identity == nil {
		return false
	}
	a.revocations.mutex.RLock()
	defer a.revocations.mutex.RUnlock()
	role, noted := a.revocations.roles[identity.UserID]
	return noted && !slices.Contains(identity.Roles, string(role))
}

// markLifetime is how long a mark lives.
func (a *Authentication) markLifetime() time.Duration {
	return cmp.Or(a.revocations.lifetime, markLifetime)
}

// mark marks the key revoked once, with one deadline that retires the mark (B1: a deadline, not a
// sweep); a key marked already keeps its mark and its timer.
func (a *Authentication) mark(id uuid.UUID) {
	lifetime := a.markLifetime()
	a.revocations.mutex.Lock()
	defer a.revocations.mutex.Unlock()
	if _, marked := a.revocations.revoked[id]; marked {
		return
	}
	if a.revocations.revoked == nil {
		a.revocations.revoked = map[uuid.UUID]struct{}{}
	}
	a.revocations.revoked[id] = struct{}{}
	time.AfterFunc(lifetime, func() { a.retire(id) })
}

// retire drops the key's mark.
func (a *Authentication) retire(id uuid.UUID) {
	a.revocations.mutex.Lock()
	defer a.revocations.mutex.Unlock()
	delete(a.revocations.revoked, id)
}

// marks is how many keys are marked revoked now.
func (a *Authentication) marks() int {
	a.revocations.mutex.RLock()
	defer a.revocations.mutex.RUnlock()
	return len(a.revocations.revoked)
}

// isRevoked says whether the key of the identity was revoked in this process, or its person
// withdrawn.
func (a *Authentication) isRevoked(identity *auth.Identity) bool {
	if identity == nil {
		return false
	}
	a.revocations.mutex.RLock()
	defer a.revocations.mutex.RUnlock()
	_, revoked := a.revocations.revoked[identity.UserID]
	return revoked || a.revocations.withdrawn[identity.UserID] != nil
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
