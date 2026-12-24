package workspace_test

import (
	"bytes"
	"context"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/workspace"
)

// meddling runs git as process.Exec does, but hands the git that has the argument its input only
// once all of it is there and change has answered what it gets.
type meddling struct {
	argument string
	change   func(input []byte) ([]byte, error)
}

func (m meddling) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, m.argument) {
		input, err := io.ReadAll(invocation.Stdin)
		if err != nil {
			return process.Result{}, err
		}
		if input, err = m.change(input); err != nil {
			return process.Result{}, err
		}
		invocation.Stdin = bytes.NewReader(input)
	}
	return process.Exec{}.Run(ctx, invocation)
}

func meddlingWorkspaces(t *testing.T, runner meddling) *workspace.Workspaces {
	t.Helper()
	created, err := workspace.New(&workspace.Options{Home: t.TempDir(), Bounds: testBounds(), Runner: runner})
	require.NoError(t, err)
	return created
}

// oneByte changes a file's first byte and keeps its size and its time, which git's and Go's look
// at a file takes for no change.
func oneByte(path string) error {
	information, err := os.Stat(path)
	if err != nil {
		return err
	}
	content, err := os.ReadFile(path) //nolint:gosec // G304: a test's own workspace
	if err != nil {
		return err
	}
	content[0] ^= 1
	if err := os.WriteFile(path, content, information.Mode().Perm()); err != nil { //nolint:gosec // G703: a test's own workspace
		return err
	}
	return os.Chtimes(path, information.ModTime(), information.ModTime())
}

// A file changed behind the writer and before it is hashed, at the first, a middle and the last
// file, is never a proven workspace: the contents decide, not the size and the time.
func TestAFileChangedBeforeItIsHashedIsRefused(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	// The base has each changed file in an older version, so that an apply meets one whose index
	// entry carries what the base's file looked like.
	base := source.commit(map[string]string{"a.txt": "old first\n", "dir/m.txt": "old middle\n", "kept.txt": "kept\n", "z.txt": "old last\n"}, "")
	commit := source.commit(map[string]string{"a.txt": "first\n", "dir/m.txt": "middle\n", "kept.txt": "kept\n", "z.txt": "last\n"}, base)
	changes := map[string]struct {
		change   func(path string) error
		mismatch bool
	}{
		"one byte, size and time kept": {oneByte, true},
		"the mode":                     {func(path string) error { return os.Chmod(path, 0o755) }, true}, //nolint:gosec // G302: the change under test
		"the file gone":                {os.Remove, false},                                               // update-index itself ends on a path that is not there
	}
	for name, changed := range changes {
		for _, file := range []string{"a.txt", "dir/m.txt", "z.txt"} {
			for way, apply := range map[string]bool{"prepared": false, "applied": true} {
				t.Run(name+" "+way+" "+file, func(t *testing.T) {
					t.Parallel()

					written := writing{source: source, base: base, commit: commit, apply: apply}

					err := written.changing(t, file, changed.change)

					require.Error(t, err)
					require.NotErrorIs(t, err, workspace.ErrTree)
					if changed.mismatch {
						require.ErrorIs(t, err, workspace.ErrMismatch)
					}
				})
			}
		}
	}
}

// writing is one writing of the commit's tree: a preparation, or an apply on a workspace at base.
type writing struct {
	source       *source
	base, commit string
	apply        bool
}

// changing writes with change run on file between its writing and its hashing, and answers the
// writing's error.
func (w writing) changing(t *testing.T, file string, change func(path string) error) error {
	t.Helper()
	source, base, commit, apply := w.source, w.base, w.commit, w.apply
	directory := filepath.Join(t.TempDir(), "workspace")
	if apply {
		directory = prepared(t, source, base)
	}
	workspaces := meddlingWorkspaces(t, meddling{argument: "--add", change: func(paths []byte) ([]byte, error) {
		return paths, change(filepath.Join(directory, file))
	}})
	if apply {
		_, err := workspaces.Apply(t.Context(), workspace.Application{
			Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: source.treeOf(commit), Commit: commit,
		})
		return err
	}
	return workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit})
}

// An object of the tree that the pack does not bring is the preparation's failure, never a proven
// workspace, though every file is right: also where the index's tree has another id than the
// run's for its legacy mode, and no difference from it.
func TestAnObjectMissingFromThePackIsRefused(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	plain := source.commit(map[string]string{"a.txt": "a\n", "dir/b.txt": "b\n"}, "")
	legacy := source.git("commit-tree", source.legacyTree("a\n"), "-m", "legacy mode")
	for name, commit := range map[string]string{"a tree as git writes it": plain, "a tree with the legacy mode": legacy} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			blob := source.git("rev-parse", commit+":a.txt")
			workspaces := meddlingWorkspaces(t, meddling{argument: "pack-objects", change: func(ids []byte) ([]byte, error) {
				return []byte(strings.Replace(string(ids), blob+"\n", "", 1)), nil
			}})

			err := workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit})

			require.ErrorContains(t, err, "write the index's tree")
			require.NotErrorIs(t, err, workspace.ErrMismatch)
			require.NotErrorIs(t, err, workspace.ErrTree)
		})
	}
}

// A git that fails while the trees are compared says nothing of the files: the preparation's own
// failure, never a mismatch. Only the legacy mode leads there with every file right.
func TestAFailedLookForTheTreeIsNoMismatch(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.git("commit-tree", source.legacyTree("a\n"), "-m", "legacy mode")
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Bounds: testBounds(), Runner: &failingRunner{matches: []string{"cat-file", "--batch-check"}, failOn: 1}})
	require.NoError(t, err)

	err = workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit})

	require.ErrorIs(t, err, errInjected)
	require.NotErrorIs(t, err, workspace.ErrMismatch)
}

// The workspace's `.git` holds the objects of the tree and of its commit, each once, in packs:
// hashing the files stores nothing.
func TestAPreparedRepositoryHoldsNoLooseObject(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(randomTree(rand.New(rand.NewPCG(3, 13))), "") //nolint:gosec // G404: a test's reproducible trees
	directory := prepared(t, source, commit)

	expected := []string{commit, source.treeOf(commit)}
	for line := range strings.SplitSeq(source.git("ls-tree", "-r", "-t", "--full-tree", commit), "\n") {
		header, _, _ := strings.Cut(line, "\t")
		expected = append(expected, strings.Fields(header)[2])
	}
	slices.Sort(expected)

	held := strings.Fields(gitIn(t, directory, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)"))
	require.Equal(t, slices.Compact(expected), held)
	require.Contains(t, gitIn(t, directory, "count-objects", "-v"), "count: 0\n")
	require.NoError(t, filepath.WalkDir(directory, func(path string, entry fs.DirEntry, err error) error {
		require.NoError(t, err)
		if entry.Type().IsRegular() && !strings.Contains(path, "/.git/") {
			information, err := entry.Info()
			require.NoError(t, err)
			require.Contains(t, []fs.FileMode{0o644, 0o755}, information.Mode().Perm(), path)
		}
		return nil
	}))
}
