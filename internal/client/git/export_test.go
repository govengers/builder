package git

import (
	"bufio"
	"context"
	"io"
	"path/filepath"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// HoldProject takes the project's lock as an Accept does, for tests outside the package; the
// returned function releases it.
func (r *Repositories) HoldProject(project uuid.UUID) func() {
	lock, _ := r.bases.LoadOrStore(project, make(chan struct{}, 1))
	held := lock.(chan struct{}) //nolint:forcetypeassert // the map holds these channels only
	held <- struct{}{}
	return func() { <-held }
}

// Hooks is where receive-pack looks for hooks: a test puts a second one beside pre-receive there.
func (r *Repositories) Hooks() string {
	return r.hooks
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
func ReadListing(answers *bufio.Reader, visit func(units.Entry) error) error {
	return readListing(answers, 3, func(fields [][]byte, entryPath []byte) error {
		return visit(units.Entry{Path: string(entryPath), Mode: string(fields[0]), ID: string(fields[2])})
	})
}

// ShortenUploadWait bounds UploadPack's wait for its hold by within.
func (r *Repositories) ShortenUploadWait(within time.Duration) { r.uploadWait = within }

// ShortenCheckWait bounds each command of the checks before a window by within.
func (r *Repositories) ShortenCheckWait(within time.Duration) { r.checkWait = within }

// ShortenRecoveryWait bounds a failed ref write's wait for the refs lock by within.
func (r *Repositories) ShortenRecoveryWait(within time.Duration) { r.recoveryWait = within }

// HoldCut takes the place of the one cut that runs; the returned function frees it.
func (r *Repositories) HoldCut() func() {
	r.cutting <- struct{}{}
	return func() { <-r.cutting }
}

// CutsWaiting is how many cuts wait for a collection's window.
func (r *Repositories) CutsWaiting() int32 { return r.cutWaits.Load() }

// SwapSteps is how many steps a swap of a copy has to be stopped after.
const SwapSteps = swapReplaced

// OnSync tells visit every path a new copy syncs before it takes the former one's place.
func (r *Repositories) OnSync(visit func(path string)) {
	r.sync = func(path string) error {
		visit(path)
		return syncPath(path)
	}
}

// StopSwapsAfter ends every swap of a copy after the step, as a stop of the process would.
func (r *Repositories) StopSwapsAfter(step int) {
	r.stopped = func(reached int) bool { return reached == step }
}

// FailSync makes every sync through the seam fail with err.
func (r *Repositories) FailSync(err error) { r.sync = func(string) error { return err } }

// FailSyncsOf makes the syncs of one path fail with err.
func (r *Repositories) FailSyncsOf(failing string, err error) {
	r.sync = func(path string) error {
		if path == failing {
			return err
		}
		return syncPath(path)
	}
}
