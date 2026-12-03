package authentication

import (
	"net/http"
	"strings"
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
func (a *Authentication) Hold(request *http.Request) (gone <-chan struct{}, release func()) {
	stream := &heldStream{gone: make(chan struct{})}
	if identity := auth.IdentityFrom(request.Context()); identity != nil {
		stream.key = identity.UserID
	}
	if presentedKey(request) == "" {
		stream.session = sessionCookie(request)
	}
	a.streams.mutex.Lock()
	if a.streams.open == nil {
		a.streams.open = map[*heldStream]struct{}{}
	}
	a.streams.open[stream] = struct{}{}
	a.streams.mutex.Unlock()
	if a.isRevoked(auth.IdentityFrom(request.Context())) {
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

// sessionCookie is the value of the request's session cookie, "" without one.
func sessionCookie(request *http.Request) string {
	for _, cookie := range request.Cookies() {
		if strings.HasSuffix(cookie.Name, cookieName) {
			return cookie.Value
		}
	}
	return ""
}
