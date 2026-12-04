package git

import (
	"context"
	"path/filepath"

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
	return r.walk(ctx, project, revision, countLimit{})
}

// DifferenceUncut is Difference without a bound.
func (r *Repositories) DifferenceUncut(ctx context.Context, project uuid.UUID, base, tree string) (model.TreeTotals, error) {
	return r.difference(ctx, project, base, tree, countLimit{})
}

// CollectionFiles are the gate and the lock of the project's object collection (B117).
func (r *Repositories) CollectionFiles(project uuid.UUID) (gate, lock string) {
	return filepath.Join(r.Path(project), collectionGate), filepath.Join(r.Path(project), collectionLock)
}

// RemoveLeftovers is the cleanup before and after a window's work, for a test that bounds it.
func RemoveLeftovers(ctx context.Context, path string) error { return removeLeftovers(ctx, path) }

// DirectoryReader is an open directory as the leftovers' removal reads it.
type DirectoryReader = directoryReader

// SetDirectoryOpener replaces how the leftovers' removal opens a directory until the test ends.
// Not for parallel tests: it changes the package's state.
func SetDirectoryOpener(test interface{ Cleanup(func()) }, open func(path string) (DirectoryReader, error)) {
	previous := openDirectory
	openDirectory = open
	test.Cleanup(func() { openDirectory = previous })
}
