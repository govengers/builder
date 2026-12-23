package workspace_test

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/workspace"
)

func TestAnApplyEqualsAFullCheckoutForRandomPairsOfTrees(t *testing.T) {
	t.Parallel()
	for seed := range uint64(16) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			random := rand.New(rand.NewPCG(seed, 11)) //nolint:gosec // G404: a test's reproducible trees
			source := newSource(t, "sha1")
			baseFiles := randomTree(random)
			base := source.commit(baseFiles, "")
			commit := source.commit(mutate(random, baseFiles), base)
			for _, snapshotBase := range []bool{false, true} {
				directory := prepared(t, source, base)

				applied, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{
					Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: source.treeOf(commit), Commit: commit, SnapshotBase: snapshotBase,
				})

				require.NoError(t, err)
				require.Positive(t, applied.Files)
				requireSameFiles(t, source.checkout(commit), directory)
				requireTimesFromIDs(t, source, source.treeOf(commit), directory)
				require.Empty(t, gitIn(t, directory, "status", "--porcelain", "--untracked-files=all"), "git status is clean")
				require.Equal(t, commit, gitIn(t, directory, "rev-parse", "HEAD"))
			}
		})
	}
}

func TestAnApplyTurnsADirectoryIntoAFileAndBack(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	directories := source.commit(map[string]string{"thing/inner.txt": "inner\n", "thing/deep/more.txt": "more\n", "kept.txt": "kept\n", "link": "->kept.txt"}, "")
	files := source.commit(map[string]string{"thing": "now a file\n", "kept.txt": "kept\n", "link/inside.txt": "the link became a directory\n"}, directories)
	again := source.commit(map[string]string{"thing/inner.txt": "inner again\n", "kept.txt": "kept\n", "link": "->thing"}, files)
	directory := prepared(t, source, directories)
	for _, commit := range []string{files, again} {
		base := gitIn(t, directory, "rev-parse", "HEAD^{tree}")

		_, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{Source: source.gitDirectory(), Directory: directory, Base: base, Tree: source.treeOf(commit), Commit: commit})

		require.NoError(t, err)
		requireSameFiles(t, source.checkout(commit), directory)
		require.Empty(t, gitIn(t, directory, "status", "--porcelain", "--untracked-files=all"))
	}
}

func TestAParentedPushIsAppliedWithHeadAtItsCommitOnBothPaths(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	defaultHead := source.commit(map[string]string{"a.txt": "a\n", "b.txt": "b\n"}, "")
	// P(T): the pushed snapshot, parented on the base (B68).
	pushed := source.commit(map[string]string{"a.txt": "a\n", "b.txt": "changed\n", "c.txt": "new\n"}, defaultHead)
	for name, snapshotBase := range map[string]bool{"a default branch's base": false, "a snapshot base": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := prepared(t, source, defaultHead)

			_, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{
				Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(defaultHead), Tree: source.treeOf(pushed), Commit: pushed, SnapshotBase: snapshotBase,
			})

			require.NoError(t, err)
			require.Equal(t, pushed, gitIn(t, directory, "rev-parse", "HEAD"))
			require.Equal(t, "commit", gitIn(t, directory, "cat-file", "-t", pushed), "HEAD names a commit .git holds")
			require.Equal(t, pushed+"\n", readFile(t, filepath.Join(directory, ".git", "shallow")))
			require.Equal(t, pushed, gitIn(t, directory, "log", "--format=%H"))
		})
	}
}

func TestARunWithRefIsAppliedWithHeadAtTheRequestedCommit(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	defaultHead := source.commit(map[string]string{"a.txt": "a\n"}, "")
	requested := source.commit(map[string]string{"a.txt": "a\n", "feature.txt": "feature\n"}, defaultHead)
	for name, snapshotBase := range map[string]bool{"a ready sandbox": false, "the snapshot-base path": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := prepared(t, source, defaultHead)

			_, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{
				Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(defaultHead), Tree: source.treeOf(requested), Commit: requested, SnapshotBase: snapshotBase,
			})

			require.NoError(t, err)
			require.Equal(t, requested, gitIn(t, directory, "rev-parse", "HEAD"), "the requested commit, carried by the exact-list pack")
			require.Equal(t, "feature\n", readFile(t, filepath.Join(directory, "feature.txt")))
		})
	}
}

func TestNoBlobOfASnapshotBaseStaysAfterAnApply(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	secret := "a caller's private snapshot\n"
	snapshot := source.commit(map[string]string{"private.txt": secret, "shared.txt": "shared\n"}, "")
	commit := source.commit(map[string]string{"shared.txt": "shared\n", "mine.txt": "mine\n"}, "")
	directory := prepared(t, source, snapshot)

	_, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{
		Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(snapshot), Tree: source.treeOf(commit), Commit: commit, SnapshotBase: true,
	})

	require.NoError(t, err)
	require.NoFileExists(t, filepath.Join(directory, "private.txt"))
	for _, object := range []string{source.gitInput(secret, "hash-object", "--stdin"), snapshot, source.treeOf(snapshot)} {
		probe := exec.CommandContext(t.Context(), "git", "-C", directory, "cat-file", "-e", object)
		require.Error(t, probe.Run(), "%s of the snapshot base is not readable in .git", object)
	}
	require.Empty(t, gitIn(t, directory, "status", "--porcelain", "--untracked-files=all"))
}

func TestAWorkspaceAtAnotherTreeIsNotAppliedTo(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	base := source.commit(map[string]string{"a.txt": "a\n"}, "")
	other := source.commit(map[string]string{"a.txt": "other\n"}, "")
	directory := prepared(t, source, base)

	_, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(other), Tree: source.treeOf(other), Commit: other})

	require.ErrorContains(t, err, "not at the base")
	require.NotErrorIs(t, err, workspace.ErrTree)
}

func TestAnApplyRefusesANewSideNoWorkspaceCanHold(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	base := source.commit(map[string]string{"a.txt": "a\n"}, "")
	blob := source.gitInput("x\n", "hash-object", "-w", "--stdin")
	tree := source.gitInput("100644 blob "+blob+"\ta.txt\n100644 blob "+blob+"\t"+strings.Repeat("n", 256)+"\n", "mktree")
	commit := source.git("commit-tree", tree, "-m", "long")
	directory := prepared(t, source, base)

	_, err := newWorkspaces(t).Apply(t.Context(), workspace.Application{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(base), Tree: tree, Commit: commit})

	require.ErrorIs(t, err, workspace.ErrTree)
	require.Equal(t, "a\n", readFile(t, filepath.Join(directory, "a.txt")), "nothing was written")
}

// Go's test cache keys a file the test opened by its size and modification time: a workspace
// prepared again at the same path replays, an equal-size change through the apply runs again
// (B92).
func TestGosTestCacheReplaysAcrossWorkspacesAndNotAfterAnEqualSizeChange(t *testing.T) {
	t.Parallel()
	goBinary, err := exec.LookPath("go")
	if err != nil {
		t.Skip("no go toolchain on PATH")
	}
	program := map[string]string{
		// a module of this run's own: the shared cache has compiled the standard library, never this test
		"go.mod":       "module example.com/cached-" + uuid.NewString() + "\n\ngo 1.22\n",
		"data.txt":     "AAAA\n",
		"data_test.go": "package cached\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\nfunc TestData(t *testing.T) {\n\tif _, err := os.ReadFile(\"data.txt\"); err != nil {\n\t\tt.Fatal(err)\n\t}\n}\n",
	}
	source := newSource(t, "sha1")
	first := source.commit(program, "")
	program["data.txt"] = "BBBB\n" // the same size
	changed := source.commit(program, first)
	directory := filepath.Join(t.TempDir(), "workspace")
	goTest := func() string {
		t.Helper()
		command := exec.CommandContext(t.Context(), goBinary, "test", "-vet=off", ".")
		command.Dir = directory
		command.Env = append(os.Environ(), "GOFLAGS=", "GOTOOLCHAIN=local", "GOWORK=off")
		output, err := command.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return string(output)
	}

	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(first), Commit: first}))
	require.NotContains(t, goTest(), "(cached)")
	require.NoError(t, os.RemoveAll(directory)) // another sandbox, at the same path
	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(first), Commit: first}))
	require.Contains(t, goTest(), "(cached)", "the same content has the same time in every workspace")

	_, err = newWorkspaces(t).Apply(t.Context(), workspace.Application{Source: source.gitDirectory(), Directory: directory, Base: source.treeOf(first), Tree: source.treeOf(changed), Commit: changed})
	require.NoError(t, err)

	require.NotContains(t, goTest(), "(cached)", "a change of equal size has another time")
}

// prepared is a workspace prepared cold at the commit.
func prepared(t *testing.T, source *source, commit string) string {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "workspace")
	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit}))
	return directory
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path) //nolint:gosec // G304: a test's own file
	require.NoError(t, err)
	return string(content)
}

// mutate answers a changed copy of files (randomTree's encoding): entries deleted, changed (some
// to the same size), turned from file to link, link to file, file to executable, file to
// directory and directory to file, and new entries.
func mutate(random *rand.Rand, files map[string]string) map[string]string {
	changed := maps.Clone(files)
	keys := slices.Sorted(maps.Keys(changed))
	for _, key := range keys {
		if _, still := changed[key]; !still {
			continue
		}
		path := strings.TrimSuffix(key, "*")
		switch random.IntN(10) {
		case 0:
			delete(changed, key)
		case 1:
			changed[key] = sameSize(changed[key])
		case 2:
			delete(changed, key)
			changed[path] = "->" + path + ".target"
		case 3:
			delete(changed, key)
			changed[path] = "was " + key + "\n"
		case 4:
			delete(changed, key)
			changed[path+"*"] = "#!/bin/sh\n"
		case 5:
			delete(changed, key)
			changed[path+"/now a directory.txt"] = "below\n"
		case 6:
			if directory, _, nested := strings.Cut(path, "/"); nested {
				for other := range changed {
					if strings.HasPrefix(other, directory+"/") {
						delete(changed, other)
					}
				}
				changed[directory] = "now a file\n"
			}
		case 7:
			changed[path+" added"] = "added\n"
		}
	}
	return changed
}

// sameSize changes content without changing its length.
func sameSize(content string) string {
	if content == "" || strings.HasPrefix(content, "->") {
		return content + "x"
	}
	replaced := []byte(content)
	replaced[0] ^= 0x01
	return string(replaced)
}
