package workspace_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/workspace"
)

// halves runs git as countingRunner does, but the git command held runs until its context ends,
// and the git command failed fails, once the held one runs.
type halves struct {
	countingRunner
	held, failed string
	// pass is how many calls of the failed command succeed before one fails.
	pass    atomic.Int64
	once    sync.Once
	holding chan struct{}
}

func newHalves(held, failed string) *halves {
	return &halves{held: held, failed: failed, holding: make(chan struct{})}
}

func (h *halves) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	switch {
	case slices.Contains(invocation.Arguments, h.held):
		h.once.Do(func() { close(h.holding) })
		<-ctx.Done()
		return process.Result{}, ctx.Err()
	case slices.Contains(invocation.Arguments, h.failed) && h.pass.Add(-1) < 0:
		<-h.holding
		return process.Result{}, errInjected
	}
	return h.countingRunner.Run(ctx, invocation)
}

// preparing is a preparation of a small tree by workspaces that run git through runner.
func preparing(t *testing.T, runner process.Runner) (*workspace.Workspaces, workspace.Preparation) {
	t.Helper()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n", "b.txt": "b\n"}, "")
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: runner, Bounds: testBounds()})
	require.NoError(t, err)
	return workspaces, workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit}
}

// ends runs a preparation and answers its error: one that does not end is the test's failure.
func ends(ctx context.Context, t *testing.T, workspaces *workspace.Workspaces, preparation workspace.Preparation) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- workspaces.Prepare(ctx, preparation) }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("the preparation did not end")
		return nil
	}
}

// The files are written beside the packing: either half's failure ends the other, which would run
// for ever here, is the preparation's answer, and leaves no git process and no pipe behind.
func TestAHalfThatFailsEndsTheOther(t *testing.T) {
	t.Parallel()
	for name, half := range map[string]struct {
		held, failed string
		pass         int64
	}{
		"the packing fails while files are written": {held: "cat-file", failed: "pack-objects"},
		"the index of the pack fails meanwhile":     {held: "cat-file", failed: "index-pack"},
		"the index of the files stands still":       {held: "update-index", failed: "pack-objects"},
		"the blobs fail while the pack is made":     {held: "pack-objects", failed: "cat-file"},
		"one writer's blobs fail, the others' not":  {held: "pack-objects", failed: "cat-file", pass: 1},
		"the hashing fails while the pack is made":  {held: "index-pack", failed: "update-index"},
		// the first listing is the survey's, which comes before both halves
		"the listing fails while the pack is made": {held: "pack-objects", failed: "ls-tree", pass: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runner := newHalves(half.held, half.failed)
			runner.pass.Store(half.pass)
			workspaces, preparation := preparing(t, runner)
			workspace.SetWriters(workspaces, 3)

			err := ends(t.Context(), t, workspaces, preparation)

			require.ErrorIs(t, err, errInjected)
			require.NotErrorIs(t, err, workspace.ErrTree)
			require.Zero(t, runner.running.Load(), "no git process is left running")
			require.Zero(t, runner.openPipes(), "no pipe of a git process is left open")
		})
	}
}

// The caller's end ends both halves.
func TestTheCallersEndEndsBothHalves(t *testing.T) {
	t.Parallel()
	for _, held := range []string{"cat-file", "update-index", "pack-objects", "index-pack"} {
		t.Run(held, func(t *testing.T) {
			t.Parallel()
			runner := newHalves(held, "")
			workspaces, preparation := preparing(t, runner)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				<-runner.holding
				cancel()
			}()

			err := ends(ctx, t, workspaces, preparation)

			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, runner.running.Load(), "no git process is left running")
			require.Zero(t, runner.openPipes(), "no pipe of a git process is left open")
		})
	}
}

// A panic of the writing ends the packing and waits for it before it goes on.
func TestAPanicOfTheWritingEndsThePacking(t *testing.T) {
	t.Parallel()
	runner := newHalves("pack-objects", "")
	workspaces, preparation := preparing(t, runner)
	workspace.PanicBeforeWriting(workspaces, "b.txt")

	panicked := recovered(func() { _ = workspaces.Prepare(t.Context(), preparation) })

	require.NotNil(t, panicked, "the panic goes on to the caller")
	require.Zero(t, runner.running.Load(), "no git process is running when the caller recovers")
	require.Zero(t, runner.openPipes(), "no pipe of a git process is left open")
}

// A tree past a bound is refused before either half begins: nothing of it is on the disk, neither
// a file nor a packed object.
func TestATreePastABoundPutsNothingOnTheDisk(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n", "big.txt": strings.Repeat("x", 100)}, "")
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Bounds: model.TreeBounds{MaximumFiles: 10, MaximumBytes: 50}})
	require.NoError(t, err)
	directory := filepath.Join(t.TempDir(), "workspace")

	err = workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit})

	require.ErrorIs(t, err, workspace.ErrTree)
	require.NoError(t, filepath.WalkDir(directory, func(path string, entry fs.DirEntry, err error) error {
		require.NoError(t, err)
		if entry.Type().IsRegular() {
			require.Contains(t, []string{"HEAD", "config", "description", "exclude"}, entry.Name(), path)
		}
		return nil
	}))
}

// orderedHalves lets the pack fail while the writing stands before its link, and the writing go on
// only once that failure has ended it. Its other gits outlive that end, so what the link is, the
// tree's fault, is still read.
type orderedHalves struct {
	atLink chan struct{}
	ended  chan struct{} // closed once the context of the writing's blobs ended
	once   sync.Once     // every writer has blobs of its own
}

func (o *orderedHalves) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	switch {
	case slices.Contains(invocation.Arguments, "pack-objects"):
		<-o.atLink
		return process.Result{}, errInjected
	case slices.Contains(invocation.Arguments, "--batch"):
		go func(done <-chan struct{}) { <-done; o.once.Do(func() { close(o.ended) }) }(ctx.Done())
	}
	return process.Exec{}.Run(context.WithoutCancel(ctx), invocation)
}

// The tree's fault is the preparation's answer also where the packing failed first: it is the
// run's, and trying again would not help it.
func TestTheTreesFaultWinsOverAFailedPacking(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	blob := source.gitInput("a\n", "hash-object", "-w", "--stdin")
	broken := source.gitInput("a\x00b", "hash-object", "-w", "--stdin")
	tree := source.gitInput("100644 blob "+blob+"\ta.txt\n120000 blob "+broken+"\tlink\n", "mktree")
	commit := source.git("commit-tree", tree, "-m", "a link with a NUL")
	runner := &orderedHalves{atLink: make(chan struct{}), ended: make(chan struct{})}
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: runner, Bounds: testBounds()})
	require.NoError(t, err)
	workspace.BeforeWriting(workspaces, func(path string) {
		if path == "link" {
			close(runner.atLink)
			<-runner.ended
		}
	})

	err = ends(t.Context(), t, workspaces, workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: tree, Commit: commit})

	require.ErrorIs(t, err, workspace.ErrTree)
}

// The pack costs no time a workspace does not need: an object the source holds loose is stored
// uncompressed, and nothing of the pack is synced.
func TestThePackIsNeitherCompressedNorSynced(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	const size = 1 << 20
	commit := source.commit(map[string]string{"zeros.txt": strings.Repeat("0", size)}, "")
	runner := &recordingRunner{}
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: runner, Bounds: testBounds()})
	require.NoError(t, err)
	directory := filepath.Join(t.TempDir(), "workspace")

	require.NoError(t, workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit}))

	packs, err := filepath.Glob(filepath.Join(directory, ".git", "objects", "pack", "*.pack"))
	require.NoError(t, err)
	require.Len(t, packs, 1)
	information, err := os.Stat(packs[0])
	require.NoError(t, err)
	require.Greater(t, information.Size(), int64(size), "a megabyte of one byte compresses to about a thousandth")
	indexing := runner.arguments("index-pack")
	require.Contains(t, indexing, "core.fsync=none")
}

// recordingRunner runs every program as process.Exec does and keeps the arguments of each.
type recordingRunner struct {
	mutex sync.Mutex
	ran   [][]string
}

func (r *recordingRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	r.mutex.Lock()
	r.ran = append(r.ran, slices.Clone(invocation.Arguments))
	r.mutex.Unlock()
	return process.Exec{}.Run(ctx, invocation)
}

// arguments are those of the first program run with the argument, nil with none.
func (r *recordingRunner) arguments(with string) []string {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	for _, arguments := range r.ran {
		if slices.Contains(arguments, with) {
			return arguments
		}
	}
	return nil
}
