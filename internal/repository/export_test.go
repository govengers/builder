package repository

import "time"

// SetUnlockTimeout bounds the fact maintenance's unlock for a test; it answers the bound before.
func SetUnlockTimeout(timeout time.Duration) time.Duration {
	before := unlockTimeout
	unlockTimeout = timeout
	return before
}

// RunSQL is what the filterable reads of runs read from, for a test of their plans.
var RunSQL = runSQL
