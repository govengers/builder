// Package authentication wires govengers/auth for builder: an API key on every API route
// (`Authorization: Bearer <key>` or `X-API-Key`), resolved from the keys builder issued, or the
// session cookie a browser got by signing in with a key (design B43, docs/ui.md) or at the
// identity provider (B159, singlesignon.go), and the
// IdentitySource the engine re-validates every socket with. A revoked key is refused from the
// commit of its revocation on, with every session it signed in, and its open sockets close at
// once (revocation.go); a sign-out closes its session's sockets at once too.
package authentication

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/auth/apikey"
	"github.com/govengers/auth/session"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// headerName is the header a key may come in besides `Authorization: Bearer`.
const headerName = "X-API-Key"

// The routes of a browser's session, outside the API (and its key) because they make the cookie
// the API then accepts.
const (
	LoginPath    = "/auth/login"
	LogoutPath   = "/auth/logout"
	IdentityPath = "/auth/me"
)

// The session's cookie and lifetimes. The cookie is HttpOnly (session.Store always sets it) and
// SameSite=Strict, or Lax with single sign-on, whose callback is a navigation from the provider's
// site that must carry it (B159). The server refuses every cross-origin write and socket upgrade
// whatever the cookie's attribute (internal/server/origin.go), and no GET changes state besides
// the two routes of single sign-on.
const (
	cookieName = "builder_session"
	// refreshInterval is how often a session re-checks that its key is still active.
	refreshInterval = time.Minute
	// maximumSessionAge is a session's absolute lifetime; then the browser signs in again.
	maximumSessionAge = 12 * time.Hour
	// maximumLoginBytes bounds the body of a login, a key of a few dozen bytes in JSON.
	maximumLoginBytes = 4 << 10
)

// Authentication authenticates the API's requests and sockets by API key or session.
type Authentication struct {
	keys     *service.KeyService
	resolver *apikey.Authenticator
	sessions *session.Store
	guard    *session.Guard
	observer auth.Observer

	revocations revocations
	streams     heldStreams
	// cookie is the session cookie's name as the store sets it.
	cookie string
	// revalidateInterval is how often a held stream's identity is checked again (streams.go).
	revalidateInterval time.Duration
	// beforeHold runs inside Hold before the stream registers; tests put a sign-out there.
	beforeHold func()
	// singleSignOn is nil without an identity provider.
	singleSignOn *singleSignOn
}

// Options configures Authentication. KeyService is required; Observer receives every
// authentication outcome. InsecureCookie drops the cookie's Secure attribute, for a deployment
// served over plain HTTP on a host other than localhost, where a browser would drop a Secure
// cookie and every sign-in would loop.
type Options struct {
	KeyService     *service.KeyService
	Observer       auth.Observer
	InsecureCookie bool
	// RefreshInterval is how often a session re-checks that its key is still active, and how
	// often a held stream's identity is checked again; a minute when zero.
	RefreshInterval time.Duration
	// MaximumSessionAge is a session's absolute lifetime; 12 hours when zero (tests shorten it).
	MaximumSessionAge time.Duration
	// SingleSignOn, when set, lets people sign in at an identity provider (B159).
	SingleSignOn *SingleSignOnOptions
}

// New wires the API key authenticator and the session store; it fails without the KeyService.
// The sessions live in memory under a key drawn at start (docs/dependencies.md): a restart signs
// every browser out, never a script with its key.
func New(options *Options) (*Authentication, error) {
	if options == nil || options.KeyService == nil {
		return nil, errors.New("authentication: Options.KeyService is required")
	}
	authentication := &Authentication{keys: options.KeyService, observer: options.Observer, revalidateInterval: cmp.Or(options.RefreshInterval, refreshInterval)}
	resolver, err := apikey.New(&apikey.Options{Resolver: authentication.resolve, HeaderName: headerName, Observer: options.Observer})
	if err != nil {
		return nil, err
	}
	authentication.resolver = resolver
	sameSite := http.SameSiteStrictMode
	if options.SingleSignOn != nil {
		sameSite = http.SameSiteLaxMode
	}
	authentication.sessions, err = newStore(options.InsecureCookie, cmp.Or(options.MaximumSessionAge, maximumSessionAge), sameSite)
	if err != nil {
		return nil, err
	}
	// session.Store names a Secure, host-only cookie on "/" with the "__Host-" prefix
	authentication.cookie = cookieName
	if !options.InsecureCookie {
		authentication.cookie = "__Host-" + cookieName
	}
	authentication.guard, err = session.NewGuard(&session.GuardOptions{
		Store: authentication.sessions, Refreshers: []session.Refresher{keyRefresher{keys: options.KeyService}},
		RefreshInterval: authentication.revalidateInterval, Observer: options.Observer,
	})
	if err != nil {
		return nil, err
	}
	if options.SingleSignOn != nil {
		authentication.singleSignOn, err = newSingleSignOn(*options.SingleSignOn, authentication)
		if err != nil {
			return nil, err
		}
	}
	return authentication, nil
}

func newStore(insecureCookie bool, maximumAge time.Duration, sameSite http.SameSite) (*session.Store, error) {
	backend, err := session.NewMemoryBackend(nil)
	if err != nil {
		return nil, err
	}
	encryptionKey := make([]byte, 32)
	_, _ = rand.Read(encryptionKey) // crypto/rand.Read never fails (Go 1.24)
	return session.NewStore(&session.StoreOptions{
		Backend: backend, EncryptionKey: encryptionKey, CookieName: cookieName, SameSite: sameSite,
		InsecureCookie: insecureCookie, MaximumAge: maximumAge,
	})
}

// Middleware puts the identity of the request's API key or session into its context and refuses
// a wrong key, and a request with neither, with 401.
func (a *Authentication) Middleware(next http.Handler) http.Handler {
	return a.resolver.Middleware()(a.guard.RequireAPI()(a.refuseRevoked(next)))
}

// refuseRevoked refuses a session whose key was revoked in this process, and a person's session
// of a former role (refuses): it stays in the store until it expires (docs/dependencies.md).
func (a *Authentication) refuseRevoked(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if a.refuses(auth.IdentityFrom(request.Context())) {
			auth.WriteError(writer, auth.ErrUnauthenticated)
			return
		}
		next.ServeHTTP(writer, request)
	})
}

// Identify re-validates a socket by the API key or the session cookie its upgrade request
// carried (livewire.IdentitySource): a revoked or unknown key and an ended session are gone
// (4401).
func (a *Authentication) Identify(ctx context.Context, request *http.Request) (*auth.Identity, error) {
	if key := presentedKey(request); key != "" {
		return a.resolve(ctx, key)
	}
	identity, err := a.guard.Identify(ctx, request)
	if err != nil {
		return nil, err
	}
	if a.refuses(identity) {
		return nil, auth.ErrUnauthenticated
	}
	return identity, nil
}

// Routes are the routes of a browser's session: how it may sign in, sign in with a key or, when
// configured, at the identity provider, sign out, and who the session is. Register them outside
// the API's authentication.
func (a *Authentication) Routes() []auth.Route {
	routes := []auth.Route{
		{Method: http.MethodGet, Path: MethodsPath, Handler: http.HandlerFunc(a.signInMethods)},
		{Method: http.MethodPost, Path: LoginPath, Handler: http.HandlerFunc(a.login)},
		{Method: http.MethodPost, Path: LogoutPath, Handler: http.HandlerFunc(a.logout)},
		{Method: http.MethodGet, Path: IdentityPath, Handler: a.Middleware(auth.IdentityHandler())},
	}
	if a.singleSignOn != nil {
		routes = append(routes, a.singleSignOnRoutes()...)
	}
	return routes
}

// loginRequest is the body of a sign-in.
type loginRequest struct {
	Key string `json:"key"`
}

// login exchanges an API key for a session: the key travels once, in the body, and the browser
// keeps only the HttpOnly cookie, which no script can read (docs/ui.md).
func (a *Authentication) login(writer http.ResponseWriter, request *http.Request) {
	identity, err := a.loginIdentity(request)
	if err == nil {
		err = a.startSession(writer, request, identity)
	}
	a.report(request.Context(), auth.ActionLogin, identity, err)
	if err != nil {
		auth.WriteError(writer, err)
		return
	}
	writeJSON(writer, http.StatusOK, auth.NewIdentityResponse(identity))
}

// loginIdentity is the identity of the key a sign-in presents. The body must be JSON from a page
// of this origin: a cross-site form cannot sign a browser in with another key (login CSRF).
func (a *Authentication) loginIdentity(request *http.Request) (*auth.Identity, error) {
	if !sameOrigin(request) || !isJSON(request) {
		return nil, auth.ErrInvalidRequest
	}
	var body loginRequest
	if err := readJSON(request, maximumLoginBytes, &body); err != nil || body.Key == "" {
		return nil, auth.ErrInvalidRequest
	}
	return a.resolve(request.Context(), strings.TrimSpace(body.Key))
}

// formerSession is the session a browser holds before a sign-in replaces it.
type formerSession struct {
	cookie   string
	identity *auth.Identity
}

// formerSession reads the request's session, before anything replaces it. It reads the store, not
// the guard: a browser without a session is no refused authentication to report.
func (a *Authentication) formerSession(request *http.Request) formerSession {
	var identity *auth.Identity
	if current, err := a.sessions.Open(request); err == nil {
		identity, _ = current.Identity(request.Context()) // nobody: nothing to re-validate
	}
	return formerSession{cookie: a.sessionCookie(request), identity: identity}
}

// replaced ends what a former session held, once a new one took its place (a key's sign-in and
// the provider's alike): its log streams, and the sockets of its identity re-validate at once, as
// at a sign-out.
func (a *Authentication) replaced(former formerSession) {
	if former.cookie != "" {
		a.endStreams(func(stream *heldStream) bool { return stream.session == former.cookie })
	}
	if former.identity != nil {
		a.revalidate(former.identity.UserID)
	}
}

// startSession issues a fresh session for identity: the request's former one ends (fixation). A
// key revoked while the session was being issued (its mark set after the key was read) ends it
// at once; one revoked later finds the session through its mark, which outlives it.
func (a *Authentication) startSession(writer http.ResponseWriter, request *http.Request, identity *auth.Identity) error {
	former := a.formerSession(request)
	started, err := a.sessions.Start(request.Context(), writer, request)
	if err != nil {
		return err
	}
	a.replaced(former) // Start revoked it
	if err := started.SaveIdentity(request.Context(), identity); err != nil {
		return err
	}
	if a.isRevoked(identity) {
		return errors.Join(auth.ErrUnauthenticated, a.endIssued(writer, request))
	}
	return nil
}

// endIssued ends the session this response just issued: session.Store ends a session only by a
// request's cookie (docs/dependencies.md), so the request is replayed with the new cookie, which
// the response set last; ending it also expires that cookie.
func (a *Authentication) endIssued(writer http.ResponseWriter, request *http.Request) error {
	issued := (&http.Response{Header: writer.Header()}).Cookies()
	if len(issued) == 0 {
		return errors.New("authentication: the issued session's cookie is missing")
	}
	replayed := request.Clone(request.Context())
	replayed.Header.Del("Cookie")
	replayed.AddCookie(issued[len(issued)-1])
	return a.sessions.End(request.Context(), writer, replayed)
}

// logout ends the request's session and expires its cookie (without one it only expires it),
// then the sockets of the session's key re-validate at once: those of this session close, those
// of the key's other sessions and scripts stay.
func (a *Authentication) logout(writer http.ResponseWriter, request *http.Request) {
	ending, _ := a.guard.Identify(request.Context(), request) // nobody: nothing to re-validate
	session := a.sessionCookie(request)
	err := a.sessions.End(request.Context(), writer, request)
	a.report(request.Context(), auth.ActionLogout, ending, err)
	if err != nil {
		auth.WriteError(writer, err)
		return
	}
	if ending != nil {
		a.revalidate(ending.UserID)
	}
	if session != "" {
		a.endStreams(func(stream *heldStream) bool { return stream.session == session })
	}
	writer.WriteHeader(http.StatusNoContent)
}

func (a *Authentication) report(ctx context.Context, action auth.Action, identity *auth.Identity, err error) {
	if a.observer == nil {
		return
	}
	outcome := auth.Outcome{Provider: actor.ProviderAPIKey, Action: action, Result: auth.ResultSuccess, Err: err, Identity: identity}
	var refusal *auth.Error
	switch {
	case errors.As(err, &refusal), errors.Is(err, auth.ErrUnauthenticated), errors.Is(err, auth.ErrInvalidRequest):
		outcome.Result = auth.ResultDenied
	case err != nil:
		outcome.Result = auth.ResultError
	}
	a.observer(ctx, outcome)
}

// resolve is the identity of an issued key (apikey.Resolver).
func (a *Authentication) resolve(ctx context.Context, key string) (*auth.Identity, error) {
	found, err := a.keys.Authenticate(ctx, key)
	if errors.Is(err, model.ErrNotFound) {
		return nil, auth.ErrUnauthenticated
	}
	if err != nil {
		return nil, err
	}
	if found.Role == model.RoleAgent {
		// An agent key may do nothing but dial the agents' socket (B82), which authenticates it
		// itself: on every other route, and for a browser's sign-in, it authenticates nothing.
		return nil, auth.ErrUnauthenticated
	}
	identity := actor.IdentityOf(*found)
	if a.isRevoked(identity) {
		return nil, auth.ErrUnauthenticated
	}
	return identity, nil
}

// keyRefresher re-checks the key a session signed in with (session.Refresher): a revoked key
// ends the session, and so does another role, which only a person's row gets (B159).
type keyRefresher struct {
	keys *service.KeyService
}

func (keyRefresher) Name() string { return actor.ProviderAPIKey }

func (r keyRefresher) Refresh(ctx context.Context, _ session.Session, identity *auth.Identity) (*auth.Identity, error) {
	if identity.UserID == uuid.Nil {
		return nil, auth.ErrUnauthenticated
	}
	found, err := r.keys.Active(ctx, identity.UserID)
	if errors.Is(err, model.ErrNotFound) {
		return nil, auth.ErrUnauthenticated
	}
	if err != nil {
		return nil, err
	}
	if found.Role == model.RoleAgent {
		return nil, auth.ErrUnauthenticated // a session never acts as an agent (B82)
	}
	if !slices.Contains(identity.Roles, string(found.Role)) {
		return nil, auth.ErrUnauthenticated // a session never turns into one of another role
	}
	return actor.IdentityOf(*found), nil
}

// presentedKey is the API key of a request, as apikey.Authenticator reads it: X-API-Key, else
// "Authorization: Bearer".
func presentedKey(request *http.Request) string {
	if key := strings.TrimSpace(request.Header.Get(headerName)); key != "" {
		return key
	}
	if scheme, key, found := strings.Cut(request.Header.Get("Authorization"), " "); found && strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(key)
	}
	return ""
}
