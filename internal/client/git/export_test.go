package git

import (
	"context"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// HoldProject takes the project's lock as an Accept does, for tests outside the package; the
// returned function releases it.
func (r *Repositories) HoldProject(project uuid.UUID) func() {
	lock, _ := r.bases.LoadOrStore(project, make(chan struct{}, 1))
	held := lock.(chan struct{}) //nolint:forcetypeassert // the map holds these channels only
	held <- struct{}{}
	return func() { <-held }
}

// WalkUncut is Walk without a bound: every entry counted, submodules included.
func (r *Repositories) WalkUncut(ctx context.Context, project uuid.UUID, revision string) (model.TreeTotals, error) {
	return r.walk(ctx, project, revision, countLimit{passed: func(model.TreeTotals) bool { return false }})
}

// DifferenceUncut is Difference without a bound.
func (r *Repositories) DifferenceUncut(ctx context.Context, project uuid.UUID, base, tree string) (model.TreeTotals, error) {
	return r.difference(ctx, project, base, tree, countLimit{passed: func(model.TreeTotals) bool { return false }})
}
