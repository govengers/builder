package git

import "github.com/google/uuid"

// HoldProject takes the project's lock as an Accept does, for tests outside the package; the
// returned function releases it.
func (r *Repositories) HoldProject(project uuid.UUID) func() {
	lock, _ := r.bases.LoadOrStore(project, make(chan struct{}, 1))
	held := lock.(chan struct{}) //nolint:forcetypeassert // the map holds these channels only
	held <- struct{}{}
	return func() { <-held }
}

// HoldRefWriter registers a git process of the project that may hold packed-refs.lock, as a
// push or an accept does; the returned function ends it.
func (r *Repositories) HoldRefWriter(project uuid.UUID) func() {
	return r.writingRefs(project)
}
