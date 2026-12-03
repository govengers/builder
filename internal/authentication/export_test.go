package authentication

import (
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
