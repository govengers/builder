package authentication

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
)

// heldStream is an open stream outside the engine (a run's log, B72) and who opened it: the key
// it acts as and, for a browser, the session's cookie value.
type heldStream struct {
	key     uuid.UUID
	session string
	gone    chan struct{}
	once    sync.Once
}

func (s *heldStream) end() { s.once.Do(func() { close(s.gone) }) }

// heldStreams are the open streams by who opened them; a revocation or a sign-out ends the
// matching ones at once (B1), as the engine re-validates its sockets.
type heldStreams struct {
	mutex sync.Mutex
	open  map[*heldStream]struct{}
}

// Hold registers the stream of an authenticated request until release: gone closes when the
// stream's key is revoked or, for a stream opened with the session cookie, when that session
// signs out or is replaced by a new sign-in in the same browser, all at once; and when a
// re-check of the request's identity every revalidateInterval refuses it (a session that expired
// or whose minute refresh found its key inactive, a key revoked by another process), as the
// engine re-validates the live socket. The stream then closes with 4401, as the live socket does.
//
// A sign-out may complete between the request's authentication and this registration, where its
// own sweep found nothing to end: so after registering, the session is looked up once more, and a
// stream whose session is gone ends at once. A sign-out after the registration ends it by its
// sweep; one of the two always sees the other.
func (a *Authentication) Hold(request *http.Request) (gone <-chan struct{}, release func()) {
	stream := &heldStream{gone: make(chan struct{})}
	identity := auth.IdentityFrom(request.Context())
	if identity != nil {
		stream.key = identity.UserID
	}
	if presentedKey(request) == "" {
		stream.session = a.sessionCookie(request)
	}
	if a.beforeHold != nil {
		a.beforeHold()
	}
	a.streams.mutex.Lock()
	if a.streams.open == nil {
		a.streams.open = map[*heldStream]struct{}{}
	}
	a.streams.open[stream] = struct{}{}
	a.streams.mutex.Unlock()
	if a.isRevoked(identity) || stream.session != "" && !a.sessionLives(request) {
		stream.end()
	}
	stopRevalidating := a.recheckHeld(request, stream)
	return stream.gone, func() {
		stopRevalidating()
		a.streams.mutex.Lock()
		delete(a.streams.open, stream)
		a.streams.mutex.Unlock()
	}
}

// revalidateBudget bounds one re-check of a held stream's identity.
const revalidateBudget = 10 * time.Second

// recheckHeld checks the identity of the stream's request again every revalidateInterval and
// ends the stream once it is refused (401). Any other failure (a store or a database that does
// not answer, a paused server, B81) keeps the stream: the next check decides. The returned
// function stops it.
func (a *Authentication) recheckHeld(request *http.Request, stream *heldStream) func() {
	ticker := time.NewTicker(a.revalidateInterval)
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover() }() // a panic only ends the re-checks (CON-001)
		for {
			select {
			case <-done:
				return
			case <-stream.gone:
				return
			case <-ticker.C:
				if a.identityRefused(request) {
					stream.end()
					return
				}
			}
		}
	}()
	return func() {
		ticker.Stop()
		close(done)
	}
}

// identityRefused says whether the request's key or session is refused now: unknown, revoked,
// expired, or a session whose refresh failed.
func (a *Authentication) identityRefused(request *http.Request) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(request.Context()), revalidateBudget)
	defer cancel()
	_, err := a.Identify(ctx, request)
	if err == nil {
		return false
	}
	status, _ := auth.ResponseFor(err)
	return status == http.StatusUnauthorized
}

// endStreams ends every held stream that matches.
func (a *Authentication) endStreams(matches func(stream *heldStream) bool) {
	a.streams.mutex.Lock()
	defer a.streams.mutex.Unlock()
	for stream := range a.streams.open {
		if matches(stream) {
			stream.end()
		}
	}
}

// sessionCookie is the value of the request's session cookie, "" without one: the cookie of
// exactly the store's name, never one whose name only ends like it (a sibling site may set one).
func (a *Authentication) sessionCookie(request *http.Request) string {
	cookie, err := request.Cookie(a.cookie)
	if err != nil {
		return ""
	}
	return cookie.Value
}

// sessionLives says whether the request's session still names an identity in the store.
func (a *Authentication) sessionLives(request *http.Request) bool {
	_, err := a.guard.Identify(context.WithoutCancel(request.Context()), request)
	return err == nil
}
