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

// SetMirroredPage sets how many projects one read of the mirrored ones answers.
func (r *ProjectRepository) SetMirroredPage(size int32) {
	r.mirroredPage = size
}
