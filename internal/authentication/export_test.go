package authentication

import "time"

// Marks is how many keys are marked revoked now.
func (a *Authentication) Marks() int { return a.marks() }

// SetMarkLifetime shortens how long a revocation's mark lives.
func (a *Authentication) SetMarkLifetime(lifetime time.Duration) { a.revocations.lifetime = lifetime }
