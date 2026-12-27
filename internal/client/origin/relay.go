// Package origin is builder's client of a project's origin, the code host whose branches the
// mirror follows (design B110, B111). git never talks to the origin: it fetches from a relay that
// listens on loopback for one fetch and forwards exactly the two requests of git's smart HTTP
// protocol, `GET info/refs?service=git-upload-pack` and `POST git-upload-pack`. Everything else,
// the dumb protocol's paths included, is refused, so git can never fall back to the dumb walker,
// which writes loose objects, indexes packs without --strict and passes a .git tree entry.
//
// The relay counts while it forwards: the answers' bytes of one fetch are bounded, a transfer
// during which no byte arrives for the stall window is aborted, and every upstream request runs
// on the fetch's context, whose deadline is the fetch's budget. The credential is added by the
// relay itself, so it is never in a git process's environment, arguments or configuration. The
// upstream client is the caller's: main gives it govengers/events' safehttp client (EVT-005),
// which checks every address in its dialer and follows no redirect.
//
// The relay also lists the origin's branches itself (ListRefs): protocol version 2's ls-refs with
// one ref-prefix line per prefix the caller asks for, since git ls-remote sends no prefix for a
// pattern and so would read every ref of the origin.
package origin

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The smart protocol's content types (git's http-protocol documentation).
const (
	advertisementType = "application/x-git-upload-pack-advertisement"
	requestType       = "application/x-git-upload-pack-request"
	resultType        = "application/x-git-upload-pack-result"
)

// userAgent starts with git/ like git's own: code hosts tell a git client by that prefix.
const userAgent = "git/builder"

// Defaults of a zero Options value.
const (
	DefaultStallTimeout        = 60 * time.Second
	DefaultMaximumRequestBytes = 64 << 20
	// DefaultMaximumListingBytes is B111's allowance of advertisement for one listing.
	DefaultMaximumListingBytes = 64 << 20
)

// forwardedRequestHeaders are the only headers of git's request the relay passes on.
var forwardedRequestHeaders = []string{"Git-Protocol", "Accept", "Content-Type", "Content-Encoding"}

// Upstream sends the relay's requests to the origin. *http.Client satisfies it. It should follow
// no redirect (safehttp's client with MaximumRedirects 0); the relay refuses a redirected answer
// anyway, but a client that follows has already sent the request, credential included, on.
type Upstream interface {
	Do(request *http.Request) (*http.Response, error)
}

// Options configures the Relay. Upstream is required.
type Options struct {
	Upstream Upstream
	// StallTimeout aborts an answer during which no byte arrived for this long, 60 s when zero
	// (B111). The origin's keepalives count: a slow preparation of a pack is no stall.
	StallTimeout time.Duration
	// MaximumRequestBytes bounds one request of git as received, gzip-compressed or not, 64 MiB
	// when zero.
	MaximumRequestBytes int64
	// MaximumListingBytes bounds the answers of one ListRefs, 64 MiB when zero (B111).
	MaximumListingBytes int64
	// Metrics counts the refusals; nil counts nothing.
	Metrics *Metrics
	// AllowHTTP admits a target on plain HTTP: an agent whose BUILDER_URL is http (B134), and
	// tests, whose origins answer plain HTTP on loopback. The origin mirror never sets it (B110).
	AllowHTTP bool
}

// Relay opens Sessions, one per fetch.
type Relay struct {
	upstream            Upstream
	stallTimeout        time.Duration
	maximumRequestBytes int64
	maximumListingBytes int64
	metrics             *Metrics
	allowHTTP           bool
}

// NewRelay builds the relay.
func NewRelay(options *Options) (*Relay, error) {
	if options == nil || options.Upstream == nil {
		return nil, errors.New("origin: Upstream is required")
	}
	if options.StallTimeout < 0 || options.MaximumRequestBytes < 0 || options.MaximumListingBytes < 0 {
		return nil, errors.New("origin: negative StallTimeout, MaximumRequestBytes or MaximumListingBytes")
	}
	upstream := options.Upstream
	if client, isClient := upstream.(*http.Client); isClient {
		withoutRedirects := *client
		withoutRedirects.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		upstream = &withoutRedirects
	}
	return &Relay{
		upstream:            upstream,
		stallTimeout:        orDefault(options.StallTimeout, DefaultStallTimeout),
		maximumRequestBytes: orDefault(options.MaximumRequestBytes, DefaultMaximumRequestBytes),
		maximumListingBytes: orDefault(options.MaximumListingBytes, DefaultMaximumListingBytes),
		metrics:             options.Metrics,
		allowHTTP:           options.AllowHTTP,
	}, nil
}

// Credential is what the relay sends as HTTP basic authentication to the origin.
type Credential struct {
	User  string
	Token string
}

// Target is the origin one Session forwards to.
type Target struct {
	// URL is the origin's https URL without user information, query or fragment (B110).
	URL *url.URL
	// Credential is optional, for a private origin.
	Credential *Credential
	// MaximumAnswerBytes bounds the answers' bytes of the whole session: the pack limit plus the
	// advertisement (B111).
	MaximumAnswerBytes int64
}

// Session is the relay of one fetch: a listener on loopback that lives until Close.
type Session struct {
	relay  *Relay
	target Target
	token  string
	cancel context.CancelFunc
	// ended says why the requests' context ended, the caller's end or the session's close; nil
	// while the session is open.
	ended   func() error
	server  *http.Server
	served  chan error
	address string

	answerBytes atomic.Int64
	closing     sync.Once
	// closed is set before Close cancels the requests still running.
	closed atomic.Bool

	mutex   sync.Mutex
	failure error
}

// Open starts a session. The requests git sends through it run on ctx, whose deadline is the
// fetch's budget; Close ends them.
func (r *Relay) Open(ctx context.Context, target Target) (*Session, error) {
	if err := r.checkURL(target.URL); err != nil {
		return nil, err
	}
	if target.MaximumAnswerBytes <= 0 {
		return nil, errors.New("origin: the target needs MaximumAnswerBytes")
	}
	token, err := newToken()
	if err != nil {
		return nil, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("origin: listen on loopback: %w", err)
	}
	sessionContext, cancel := context.WithCancel(ctx)
	session := &Session{
		relay:   r,
		target:  target,
		token:   token,
		cancel:  cancel,
		ended:   sessionContext.Err,
		served:  make(chan error, 1),
		address: listener.Addr().String(),
	}
	session.server = &http.Server{
		Handler:           http.HandlerFunc(session.serve),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return sessionContext },
	}
	go func() { session.served <- session.server.Serve(listener) }()
	return session, nil
}

// checkURL admits B110's origin URLs: https (or http with AllowHTTP), a host, no user information, query or fragment.
func (r *Relay) checkURL(origin *url.URL) error {
	switch {
	case origin == nil || origin.Host == "":
		return errors.New("origin: the target needs a URL with a host")
	case origin.Scheme != "https" && (!r.allowHTTP || origin.Scheme != "http"):
		return fmt.Errorf("origin: the target's scheme %q is not https", origin.Scheme)
	case origin.User != nil:
		return errors.New("origin: the target's URL carries user information")
	case origin.RawQuery != "" || origin.ForceQuery || origin.Fragment != "" || origin.RawFragment != "":
		return errors.New("origin: the target's URL carries a query or a fragment")
	}
	return nil
}

// URL is what git fetches from.
func (s *Session) URL() string {
	return "http://" + s.address + "/" + s.token + "/"
}

// Token is the secret part of URL, which admits git to the session.
func (s *Session) Token() string {
	return s.token
}

// AnswerBytes is what the origin's answers brought so far.
func (s *Session) AnswerBytes() int64 {
	return s.answerBytes.Load()
}

// Failure is the first reason the session refused or failed a request, nil when none.
func (s *Session) Failure() error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.failure
}

// Close stops the listener and every request still running, and returns the session's Failure.
// A second call only returns it.
func (s *Session) Close() error {
	s.closing.Do(s.shutdown)
	return s.Failure()
}

func (s *Session) shutdown() {
	s.closed.Store(true)
	s.cancel()
	shutdownContext, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err := s.server.Shutdown(shutdownContext); err != nil {
		_ = s.server.Close() // the handlers are cancelled; what is left are idle connections
	}
	if err := <-s.served; err != nil && !errors.Is(err, http.ErrServerClosed) {
		s.fail(fmt.Errorf("origin: relay listener: %w", err))
	}
}

// fail records the session's first failure.
func (s *Session) fail(err error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.failure == nil {
		s.failure = err
	}
}

// refuse records a refusal, counts it and answers git.
func (s *Session) refuse(writer http.ResponseWriter, reason Reason, detail string, status int) {
	s.fail(s.refusal(reason, detail))
	http.Error(writer, "refused by the relay", status)
}

func newToken() (string, error) {
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return "", fmt.Errorf("origin: token: %w", err)
	}
	return hex.EncodeToString(token[:]), nil
}

// upstreamURL is the origin's URL with the smart protocol's path appended; an escaped path keeps
// its escapes.
func (s *Session) upstreamURL(path, query string) string {
	upstream := *s.target.URL
	upstream.Path = strings.TrimSuffix(upstream.Path, "/") + path
	if upstream.RawPath != "" {
		upstream.RawPath = strings.TrimSuffix(upstream.RawPath, "/") + path
	}
	upstream.RawQuery = query
	return upstream.String()
}

// authorize adds the relay's own headers to a request to the origin.
func (s *Session) authorize(request *http.Request) {
	request.Header.Set("User-Agent", userAgent)
	request.Header.Set("Accept-Encoding", "identity")
	if credential := s.target.Credential; credential != nil {
		request.SetBasicAuth(credential.User, credential.Token)
	}
}

func orDefault[T comparable](value, fallback T) T {
	var zero T
	if value == zero {
		return fallback
	}
	return value
}
