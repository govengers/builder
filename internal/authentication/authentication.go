// Package authentication wires govengers/auth for builder: an API key on every API route
// (`Authorization: Bearer <key>` or `X-API-Key`), resolved from the keys builder issued, and the
// IdentitySource the engine re-validates every socket with. A revoked key is refused at its next
// request and closes its sockets at their next re-validation. There are no users, sessions or
// logins in M1.
package authentication

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/govengers/auth"
	"github.com/govengers/auth/apikey"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// headerName is the header a key may come in besides `Authorization: Bearer`.
const headerName = "X-API-Key"

// Authentication authenticates the API's requests and sockets.
type Authentication struct {
	keys     *service.KeyService
	resolver *apikey.Authenticator
}

// Options configures Authentication. KeyService is required; Observer receives every
// authentication outcome.
type Options struct {
	KeyService *service.KeyService
	Observer   auth.Observer
}

// New wires the API key authenticator; it fails without the KeyService.
func New(options *Options) (*Authentication, error) {
	if options == nil || options.KeyService == nil {
		return nil, errors.New("authentication: Options.KeyService is required")
	}
	authentication := &Authentication{keys: options.KeyService}
	resolver, err := apikey.New(&apikey.Options{Resolver: authentication.resolve, HeaderName: headerName, Observer: options.Observer})
	if err != nil {
		return nil, err
	}
	authentication.resolver = resolver
	return authentication, nil
}

// Middleware puts the identity of the request's API key into its context, refuses a wrong key
// with 401 and a request without a key with 401 too: every API route needs one.
func (a *Authentication) Middleware(next http.Handler) http.Handler {
	required := http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if auth.IdentityFrom(request.Context()) == nil {
			auth.WriteError(writer, auth.ErrUnauthenticated)
			return
		}
		next.ServeHTTP(writer, request)
	})
	return a.resolver.Middleware()(required)
}

// Identify re-validates a socket by the API key its upgrade request carried
// (livewire.IdentitySource): a revoked or unknown key is gone (4401).
func (a *Authentication) Identify(ctx context.Context, request *http.Request) (*auth.Identity, error) {
	key := presentedKey(request)
	if key == "" {
		return nil, auth.ErrUnauthenticated
	}
	return a.resolve(ctx, key)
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
		// itself: on every other route it authenticates nothing.
		return nil, auth.ErrUnauthenticated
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
