package authentication

import (
	"context"
	"net/http"
	"sync"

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
// signs out. The stream then closes with 4401, as the live socket does.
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
	return stream.gone, func() {
		a.streams.mutex.Lock()
		delete(a.streams.open, stream)
		a.streams.mutex.Unlock()
	}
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
