package authentication

import (
	"context"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/auth"
)

// Marks is how many keys are marked revoked now.
func (a *Authentication) Marks() int { return a.marks() }

// SetMarkLifetime shortens how long a revocation's mark lives.
func (a *Authentication) SetMarkLifetime(lifetime time.Duration) { a.revocations.lifetime = lifetime }

// StartSession issues a session for identity as a sign-in does after the key was read.
func (a *Authentication) StartSession(writer http.ResponseWriter, request *http.Request, identity *auth.Identity) error {
	return a.startSession(writer, request, identity)
}

// ForgetMark drops the key's mark before its deadline.
func (a *Authentication) ForgetMark(id uuid.UUID) { a.retire(id) }

// BeforeHold runs hook inside Hold, after the request authenticated and before the stream
// registers.
func (a *Authentication) BeforeHold(hook func()) { a.beforeHold = hook }

// CookieName is the session cookie's name as the store sets it.
func (a *Authentication) CookieName() string { return a.cookie }

// Issuer is the provider single sign-on was configured with.
func (a *Authentication) Issuer() string { return a.singleSignOn.options.Issuer }

// SignInPerson is the provider's OnLogin.
func (a *Authentication) SignInPerson(ctx context.Context, signedIn *auth.Identity) (*auth.Identity, error) {
	return a.signInPerson(ctx, signedIn)
}

// BeforeNoteSignIn runs hook in every sign-in at the provider, between the row's write and the
// noting of its role.
func (a *Authentication) BeforeNoteSignIn(hook func()) { a.singleSignOn.beforeNote = hook }
