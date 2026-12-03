// Package authentication wires govengers/auth for builder: an API key on every API route
// (`Authorization: Bearer <key>` or `X-API-Key`), resolved from the keys builder issued, or the
// session cookie a browser got by signing in with a key (design B43, docs/ui.md), and the
// IdentitySource the engine re-validates every socket with. A revoked key is refused at its next
// request and closes its sockets at their next re-validation; a session signed in with it ends
// at its next refresh, within a minute.
package authentication

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"net/http"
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
// SameSite=Strict: no other site's page sends it, which is the API's defence against cross-site
// requests; builder has no redirect login that Strict would break.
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
}

// Options configures Authentication. KeyService is required; Observer receives every
// authentication outcome. InsecureCookie drops the cookie's Secure attribute, for a deployment
// served over plain HTTP on a host other than localhost, where a browser would drop a Secure
// cookie and every sign-in would loop.
type Options struct {
	KeyService     *service.KeyService
	Observer       auth.Observer
	InsecureCookie bool
	// RefreshInterval is how often a session re-checks that its key is still active; a minute
	// when zero.
	RefreshInterval time.Duration
}

// New wires the API key authenticator and the session store; it fails without the KeyService.
// The sessions live in memory under a key drawn at start (docs/dependencies.md): a restart signs
// every browser out, never a script with its key.
func New(options *Options) (*Authentication, error) {
	if options == nil || options.KeyService == nil {
		return nil, errors.New("authentication: Options.KeyService is required")
	}
	authentication := &Authentication{keys: options.KeyService, observer: options.Observer}
	resolver, err := apikey.New(&apikey.Options{Resolver: authentication.resolve, HeaderName: headerName, Observer: options.Observer})
	if err != nil {
		return nil, err
	}
	authentication.resolver = resolver
	authentication.sessions, err = newStore(options.InsecureCookie)
	if err != nil {
		return nil, err
	}
	authentication.guard, err = session.NewGuard(&session.GuardOptions{
		Store: authentication.sessions, Refreshers: []session.Refresher{keyRefresher{keys: options.KeyService}},
		RefreshInterval: cmp.Or(options.RefreshInterval, refreshInterval), Observer: options.Observer,
	})
	if err != nil {
		return nil, err
	}
	return authentication, nil
}

func newStore(insecureCookie bool) (*session.Store, error) {
	backend, err := session.NewMemoryBackend(nil)
	if err != nil {
		return nil, err
	}
	encryptionKey := make([]byte, 32)
	_, _ = rand.Read(encryptionKey) // crypto/rand.Read never fails (Go 1.24)
	return session.NewStore(&session.StoreOptions{
		Backend: backend, EncryptionKey: encryptionKey, CookieName: cookieName, SameSite: http.SameSiteStrictMode,
		InsecureCookie: insecureCookie, MaximumAge: maximumSessionAge,
	})
}

// Middleware puts the identity of the request's API key or session into its context and refuses
// a wrong key, and a request with neither, with 401.
func (a *Authentication) Middleware(next http.Handler) http.Handler {
	return a.resolver.Middleware()(a.guard.RequireAPI()(next))
}

// Identify re-validates a socket by the API key or the session cookie its upgrade request
// carried (livewire.IdentitySource): a revoked or unknown key and an ended session are gone
// (4401).
func (a *Authentication) Identify(ctx context.Context, request *http.Request) (*auth.Identity, error) {
	if key := presentedKey(request); key != "" {
		return a.resolve(ctx, key)
	}
	return a.guard.Identify(ctx, request)
}

// Routes are the routes of a browser's session: sign in with a key, sign out, and who the
// session is. Register them outside the API's authentication.
func (a *Authentication) Routes() []auth.Route {
	return []auth.Route{
		{Method: http.MethodPost, Path: LoginPath, Handler: http.HandlerFunc(a.login)},
		{Method: http.MethodPost, Path: LogoutPath, Handler: http.HandlerFunc(a.logout)},
		{Method: http.MethodGet, Path: IdentityPath, Handler: a.Middleware(auth.IdentityHandler())},
	}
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

// startSession issues a fresh session for identity: the request's former one ends (fixation).
func (a *Authentication) startSession(writer http.ResponseWriter, request *http.Request, identity *auth.Identity) error {
	started, err := a.sessions.Start(request.Context(), writer, request)
	if err != nil {
		return err
	}
	return started.SaveIdentity(request.Context(), identity)
}

// logout ends the request's session and expires its cookie; without one it only expires it.
func (a *Authentication) logout(writer http.ResponseWriter, request *http.Request) {
	err := a.sessions.End(request.Context(), writer, request)
	a.report(request.Context(), auth.ActionLogout, nil, err)
	if err != nil {
		auth.WriteError(writer, err)
		return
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
	return actor.IdentityOf(*found), nil
}

// keyRefresher re-checks the key a session signed in with (session.Refresher): a revoked key
// ends the session.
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
