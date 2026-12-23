package authentication

// Single sign-on (design B159): a person signs in at an OpenID Connect provider and needs no API
// key. govengers/auth runs the flow; builder gives the person a row among the keys, so that
// sessions, revocation, sockets, log streams and the audit treat them as any key.

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/auth/oidc"
	"golang.org/x/sync/singleflight"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
)

// The routes of single sign-on. MethodsPath says whether it is offered; the other two are the
// provider's, the only ones of govengers/auth's routes builder mounts.
const (
	MethodsPath      = "/auth/methods"
	SingleSignOnPath = "/auth/oidc/login"
	CallbackPath     = "/auth/oidc/callback"
)

const (
	singleSignOnProvider = "oidc"
	// pathPrefix is where the provider's routes are; its own default would repeat the name.
	pathPrefix = "/auth/oidc"
	// failurePath is the page a failed sign-in lands on, with its code in the query.
	failurePath = "/login"
	// discoveryBudget bounds one attempt to reach the provider.
	discoveryBudget = 10 * time.Second
	// signInBudget bounds the database's part of one sign-in, which every other sign-in waits for.
	signInBudget = 10 * time.Second
)

// The codes of a refused sign-in that are builder's own; the others are govengers/auth's.
const (
	codeNoRole              = "no_role"
	codeRevoked             = "revoked"
	codeProviderUnavailable = "provider_unavailable"
)

// SingleSignOnOptions configures single sign-on; all fields are required.
type SingleSignOnOptions struct {
	Issuer, ClientID, ClientSecret string
	// ExternalURL is the origin browsers reach builder at; the provider redirects to
	// ExternalURL + CallbackPath.
	ExternalURL string
	// AdminRole and MemberRole are the client roles that give builder's roles.
	AdminRole, MemberRole string
}

// singleSignOn is the configured provider, reached at its first use: a provider that is down
// never stops builder's start.
type singleSignOn struct {
	options  SingleSignOnOptions
	provider oidc.Options
	// handlers are the provider's login and callback by path, once discovery succeeded.
	handlers    atomic.Pointer[map[string]http.Handler]
	discovering singleflight.Group
	// signIns makes one sign-in at a time decide on a person, write the row and note the role, so
	// that the roles in memory follow the order of the database.
	signIns sync.Mutex
	// beforeNote runs between the row's write and noting its role; tests pause a sign-in there.
	beforeNote func()
}

func newSingleSignOn(options SingleSignOnOptions, authentication *Authentication) (*singleSignOn, error) {
	for _, value := range []string{options.Issuer, options.ClientID, options.ClientSecret, options.ExternalURL, options.AdminRole, options.MemberRole} {
		if value == "" {
			return nil, errors.New("authentication: every field of SingleSignOnOptions is required")
		}
	}
	return &singleSignOn{options: options, provider: oidc.Options{
		Name: singleSignOnProvider, Issuer: options.Issuer, ClientID: options.ClientID, ClientSecret: options.ClientSecret,
		ExternalURL: options.ExternalURL, PathPrefix: pathPrefix, ErrorURL: failurePath, Sessions: authentication.sessions, OnLogin: authentication.signInPerson, Observer: authentication.observeSingleSignOn,
	}}, nil
}

// routes are the provider's handlers: from the first discovery that succeeded on. Callers that
// arrive during an attempt share its outcome; after a failure the next one tries again.
func (s *singleSignOn) routes() (map[string]http.Handler, error) {
	if found := s.handlers.Load(); found != nil {
		return *found, nil
	}
	_, err, _ := s.discovering.Do("", func() (any, error) {
		if s.handlers.Load() != nil {
			return struct{}{}, nil
		}
		// not the request's context: the provider outlives the request that found it
		ctx, cancel := context.WithTimeout(context.Background(), discoveryBudget)
		defer cancel()
		options := s.provider
		provider, err := oidc.New(ctx, &options)
		if err != nil {
			return struct{}{}, err
		}
		handlers := map[string]http.Handler{}
		for _, route := range provider.Routes() {
			if route.Path == SingleSignOnPath || route.Path == CallbackPath {
				handlers[route.Path] = route.Handler
			}
		}
		s.handlers.Store(&handlers)
		return struct{}{}, nil
	})
	if err != nil {
		return nil, err
	}
	return *s.handlers.Load(), nil
}

// singleSignOnRoutes are the provider's two routes, mounted before the provider was reached.
func (a *Authentication) singleSignOnRoutes() []auth.Route {
	return []auth.Route{
		{Method: http.MethodGet, Path: SingleSignOnPath, Handler: a.throughProvider(SingleSignOnPath, auth.ActionLogin)},
		{Method: http.MethodGet, Path: CallbackPath, Handler: a.throughProvider(CallbackPath, auth.ActionCallback)},
	}
}

// throughProvider serves path with the provider's handler. A callback that issued a session
// ends what the browser's former one held, as startSession does.
func (a *Authentication) throughProvider(path string, action auth.Action) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		handlers, err := a.singleSignOn.routes()
		if err != nil {
			a.reportUnavailable(request.Context(), action, err)
			writer.Header().Set("Cache-Control", "no-store")
			target := a.singleSignOn.options.ExternalURL + failurePath + "?" + url.Values{"code": {codeProviderUnavailable}}.Encode()
			http.Redirect(writer, request, target, http.StatusFound)
			return
		}
		var former formerSession
		if action == auth.ActionCallback {
			former = a.formerSession(request)
		}
		handlers[path].ServeHTTP(writer, request)
		if action == auth.ActionCallback && a.issuedSession(writer) {
			a.replaced(former)
		}
	})
}

// issuedSession says whether the response sets the session cookie.
func (a *Authentication) issuedSession(writer http.ResponseWriter) bool {
	return slices.ContainsFunc((&http.Response{Header: writer.Header()}).Cookies(), func(cookie *http.Cookie) bool {
		return cookie.Name == a.cookie
	})
}

func (a *Authentication) reportUnavailable(ctx context.Context, action auth.Action, err error) {
	if a.observer != nil {
		a.observer(ctx, auth.Outcome{Provider: singleSignOnProvider, Action: action, Result: auth.ResultError, Err: err})
	}
}

// observeSingleSignOn passes the provider's outcomes on. A refused or failed one names the
// person by the id of their row only: the provider's subject, name and address stay out of the
// logs (B159).
func (a *Authentication) observeSingleSignOn(ctx context.Context, outcome auth.Outcome) {
	if a.observer == nil {
		return
	}
	if identity := outcome.Identity; identity != nil && outcome.Result != auth.ResultSuccess {
		id := identity.UserID // the row's identity already, past OnLogin
		if id == uuid.Nil {
			id = a.singleSignOn.personID(identity.Subject)
		}
		outcome.Identity = &auth.Identity{Provider: identity.Provider, Subject: id.String(), UserID: id}
	}
	a.observer(ctx, outcome)
}

// personID is the id of the row of the provider's subject.
func (s *singleSignOn) personID(subject string) uuid.UUID {
	return model.Person{Issuer: s.options.Issuer, Subject: subject}.ID()
}

// withdrawPerson withdraws what a person without a role still holds, when they have a row.
func (a *Authentication) withdrawPerson(ctx context.Context, id uuid.UUID) error {
	_, err := a.keys.Active(ctx, id)
	if errors.Is(err, model.ErrNotFound) {
		return nil // never signed in, or revoked: nothing is held
	}
	// The provider has said there is no role: a failed lookup (the browser gone, the database
	// down) does not keep what the person holds.
	a.withdraw(id)
	return err
}

// signInPerson is the provider's OnLogin: the identity of the person's row among the keys, made
// or brought up to date with the role the provider gives now. It is the identity of a key, so
// everything that knows keys knows the person.
func (a *Authentication) signInPerson(ctx context.Context, signedIn *auth.Identity) (*auth.Identity, error) {
	a.singleSignOn.signIns.Lock()
	defer a.singleSignOn.signIns.Unlock()
	ctx, cancel := context.WithTimeout(ctx, signInBudget)
	defer cancel()
	role, found := a.singleSignOn.roleOf(signedIn.OIDCClientRoles)
	if !found {
		if err := a.withdrawPerson(ctx, a.singleSignOn.personID(signedIn.Subject)); err != nil {
			return nil, err
		}
		return nil, &auth.Error{Kind: auth.ErrForbidden, Code: codeNoRole, Reason: "no role of builder"}
	}
	key, err := a.keys.SignInPerson(ctx, model.Person{
		Issuer: a.singleSignOn.options.Issuer, Subject: signedIn.Subject, Username: signedIn.Username, Email: signedIn.Email, Role: role,
	})
	revoked := &auth.Error{Kind: auth.ErrForbidden, Code: codeRevoked, Reason: "the person was revoked"}
	if errors.Is(err, model.ErrKeyRevoked) {
		return nil, revoked
	}
	if err != nil {
		return nil, err
	}
	if a.singleSignOn.beforeNote != nil {
		a.singleSignOn.beforeNote()
	}
	// noted before the sockets re-validate: those of a former role close now
	a.noteSignIn(key.ID, key.Role)
	a.revalidate(key.ID)
	// A revocation committed since the upsert marked the key: no session for it. One committed
	// later finds the session through its mark, as after a sign-in with a key.
	person := actor.IdentityOf(*key)
	if a.isRevoked(person) {
		return nil, revoked
	}
	return person, nil
}

// roleOf is builder's role of the client roles; nothing else gives one.
func (s *singleSignOn) roleOf(clientRoles []string) (model.Role, bool) {
	switch {
	case slices.Contains(clientRoles, s.options.AdminRole):
		return model.RoleAdmin, true
	case slices.Contains(clientRoles, s.options.MemberRole):
		return model.RoleMember, true
	default:
		return "", false
	}
}

// methods is the body of MethodsPath.
type methods struct {
	// SingleSignOn is the absolute address a browser signs in at, null without single sign-on:
	// absolute, so a second host name of the server leads to the one the provider knows.
	SingleSignOn *string `json:"singleSignOn"`
}

// signInMethods says how a browser may sign in besides with a key.
func (a *Authentication) signInMethods(writer http.ResponseWriter, _ *http.Request) {
	var offered methods
	if a.singleSignOn != nil {
		address := a.singleSignOn.options.ExternalURL + SingleSignOnPath
		offered.SingleSignOn = &address
	}
	writeJSON(writer, http.StatusOK, offered)
}
