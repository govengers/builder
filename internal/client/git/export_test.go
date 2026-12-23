package git

import (
	"context"
	"io"
	"path/filepath"
	"time"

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

// IsolatedEnvironment exposes the environment of every git process.
func IsolatedEnvironment(home string) []string {
	return isolatedEnvironment(home)
}

// CreateScratch and ValidateScratch expose the two halves of FetchMirror around the fetch, so a
// test can place what an origin would have sent.
func (r *Repositories) CreateScratch(ctx context.Context, fetch MirrorFetch) (string, error) {
	return r.createScratch(ctx, fetch)
}

func (r *Repositories) ValidateScratch(ctx context.Context, directory string, fetch MirrorFetch) (*MirrorFetched, error) {
	return r.validate(ctx, directory, fetch)
}

// MirrorPrerequisite exposes the judgement of `git version --build-options`.
func MirrorPrerequisite(output string) error {
	return mirrorPrerequisite(output)
}

// CollectionFiles are the gate and the lock of the project's object collection (B117).
func (r *Repositories) CollectionFiles(project uuid.UUID) (gate, lock string) {
	return filepath.Join(r.Path(project), collectionGate), filepath.Join(r.Path(project), collectionLock)
}

// CheckPackIndex opens and closes a pack's index as the validation does.
func CheckPackIndex(path string) error {
	index, err := openPackIndex(path)
	if err == nil {
		index.close()
	}
	return err
}

// GitSays exposes the test of git's own lines.
func GitSays(text, phrase string) bool { return gitSays(text, phrase) }

// RemoveLeftovers is the cleanup before and after a window's work, for a test that bounds it.
func RemoveLeftovers(ctx context.Context, path string) error { return removeLeftovers(ctx, path) }

// DirectoryReader is an open directory as the leftovers' removal reads it.
type DirectoryReader = directoryReader

// RemoveLeftoversOpening is RemoveLeftovers with each directory opened by open, a test's own
// file system.
func RemoveLeftoversOpening(ctx context.Context, path string, open func(path string) (DirectoryReader, error)) error {
	return leftoverRemover{open: open}.remove(ctx, path)
}

// TestCall is one git as the package runs it: in Directory, writing the refs of Refs (empty for
// none), with limits when Limited, on Stdin.
type TestCall struct {
	Directory, Refs            string
	Limited, OwnGroup          bool
	Stdin                      io.Reader
	Configuration, Environment []string
}

// GitCall runs git with arguments as call says.
func (r *Repositories) GitCall(ctx context.Context, call TestCall, arguments ...string) ([]byte, error) {
	run := gitCall{arguments: arguments, refs: call.Refs, stdin: call.Stdin, configuration: call.Configuration, environment: call.Environment, ownGroup: call.OwnGroup}
	if call.Limited {
		run.limits = &model.FetchLimits{}
	}
	return r.git(ctx, call.Directory, run)
}

// ErrUnfencedRefWriter is the refusal of a ref writer without its refs lock.
var ErrUnfencedRefWriter = errUnfencedRefWriter

// ErrHiddenTarget is the refusal of a call whose subcommand or repository could be hidden.
var ErrHiddenTarget = errHiddenTarget

// ClassifyStepFailure classifies a failed git process of a step as the step does.
func ClassifyStepFailure(ctx context.Context, err error) error {
	return stepProcess{subcommand: "fetch"}.failure(ctx, err)
}

// MirrorStderrBytes is the bound of a step's git's standard error.
const MirrorStderrBytes = mirrorStderrBytes

// RecoverRefLocks runs a failed write's recovery of the repository's stale ref locks.
func (r *Repositories) RecoverRefLocks(ctx context.Context, repository string) error {
	return r.recoverRefLocks(ctx, repository)
}

// ReadListing parses an `ls-tree -z` listing as Tree's Entries does.
var ReadListing = readListing

// ShortenUploadWait bounds UploadPack's wait for its hold by within.
func (r *Repositories) ShortenUploadWait(within time.Duration) { r.uploadWait = within }

// ShortenCheckWait bounds each command of the checks before a window by within.
func (r *Repositories) ShortenCheckWait(within time.Duration) { r.checkWait = within }

// ShortenRecoveryWait bounds a failed ref write's wait for the refs lock by within.
func (r *Repositories) ShortenRecoveryWait(within time.Duration) { r.recoveryWait = within }
