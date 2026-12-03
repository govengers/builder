package git_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// TestTheDifferenceCountsAsTheWalkDoes is B92's property: for random pairs of trees, the totals of
// the parent's tree plus the difference equal the walk of the child's tree, exactly as B71's bound
// counts. The changes cover adds, deletions, content changes, kind changes between a file, a
// symlink, a directory and a submodule entry, the executable bit, and a submodule entry that stays
// as it is (which the difference never shows). Seeds are fixed, so a run is the same every time.
func TestTheDifferenceCountsAsTheWalkDoes(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	gitlinkTarget := caller.commit(caller.tree())

	// 16 seeds in every run of the suite, serial git processes all: the arithmetic held over 1 500
	// seeds once; the sample guards it against a change.
	for seed := range uint64(16) {
		random := rand.New(rand.NewPCG(seed, 92)) //nolint:gosec // G404: a test's reproducible trees
		names := randomNames(random)
		emptyWorkingTree(t, caller)
		parentEntries := randomEntries(random, names)
		parentTree := writeEntries(t, caller, parentEntries, gitlinkTarget)
		childEntries := changeEntries(random, parentEntries, names)
		childTree := writeEntries(t, caller, childEntries, gitlinkTarget)
		parent, child := caller.commit(parentTree), caller.commit(childTree)
		caller.git("push", "--quiet", "--force", repositories.Path(project), parent+":refs/bases/parent", child+":refs/bases/child")

		parentTotals, err := repositories.Walk(t.Context(), project, parentTree)
		require.NoError(t, err)
		childTotals, err := repositories.Walk(t.Context(), project, childTree)
		require.NoError(t, err)
		difference, err := repositories.Difference(t.Context(), project, parentTree, childTree)
		require.NoError(t, err)
		require.Equal(t, childTotals, parentTotals.Plus(difference), "seed %d", seed)
		require.Equal(t, expectedTotals(childEntries), childTotals, "seed %d: the walk counts as B71 says", seed)
	}
}

func TestParentTreeNamesTheFirstParentsTree(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("a.txt", "a")
	baseTree := caller.tree()
	base := caller.commit(baseTree)
	caller.write("b.txt", "b")
	child := strings.TrimSpace(caller.git("commit-tree", "-p", base, "-m", "child", caller.tree()))
	caller.git("push", "--quiet", repositories.Path(project), child+":refs/bases/child")

	parent, err := repositories.ParentTree(t.Context(), project, child)
	require.NoError(t, err)
	require.Equal(t, baseTree, parent)
	none, err := repositories.ParentTree(t.Context(), project, base)
	require.NoError(t, err)
	require.Empty(t, none, "a parentless snapshot")
}

// kind is what an entry of a tree is.
type kind int

const (
	regular kind = iota
	executable
	symlink
	submodule
)

// entry is one entry of a random tree: its kind and, for a file or symlink, its content.
type entry struct {
	kind    kind
	content string
}

// randomNames are paths of random depth, some nested below others' names (a file in one tree, a
// directory in the other).
func randomNames(random *rand.Rand) []string {
	names := []string{"a", "a/b", "a/b/c", "d/e", "d/f", "g", "h/i/j", "h/i", "k.txt", "l/m.txt"}
	for index := range 6 {
		names = append(names, fmt.Sprintf("n%d/o%d", random.IntN(3), index))
	}
	return names
}

func randomEntries(random *rand.Rand, names []string) map[string]entry {
	entries := map[string]entry{}
	for _, name := range names {
		if random.IntN(2) == 0 {
			entries[name] = randomEntry(random)
		}
	}
	return withoutConflicts(entries)
}

func randomEntry(random *rand.Rand) entry {
	content := strings.Repeat("x", random.IntN(40))
	return entry{kind: kind(random.IntN(4)), content: content}
}

// changeEntries adds, deletes and changes about half the entries; the rest stay as they are, a
// submodule entry among them.
func changeEntries(random *rand.Rand, parent map[string]entry, names []string) map[string]entry {
	child := map[string]entry{}
	for name, current := range parent {
		child[name] = current
	}
	for _, name := range names {
		switch random.IntN(4) {
		case 0:
			delete(child, name)
		case 1:
			child[name] = randomEntry(random)
		}
	}
	return withoutConflicts(child)
}

// withoutConflicts drops an entry whose path is a directory of another entry: a tree cannot hold
// both.
func withoutConflicts(entries map[string]entry) map[string]entry {
	for name := range entries {
		for other := range entries {
			if strings.HasPrefix(other, name+"/") {
				delete(entries, name)
				break
			}
		}
	}
	return entries
}

func emptyWorkingTree(t *testing.T, caller *checkout) {
	t.Helper()
	caller.git("rm", "-r", "-q", "--cached", "--ignore-unmatch", ".")
	files, err := os.ReadDir(caller.directory)
	require.NoError(t, err)
	for _, file := range files {
		if file.Name() != ".git" {
			require.NoError(t, os.RemoveAll(filepath.Join(caller.directory, file.Name())))
		}
	}
}

// writeEntries makes the working tree and the index hold exactly entries and answers the tree.
func writeEntries(t *testing.T, caller *checkout, entries map[string]entry, gitlinkTarget string) string {
	t.Helper()
	emptyWorkingTree(t, caller)
	var gitlinks []string
	for name, current := range entries {
		path := filepath.Join(caller.directory, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		switch current.kind {
		case regular:
			require.NoError(t, os.WriteFile(path, []byte(current.content), 0o600))
		case executable:
			require.NoError(t, os.WriteFile(path, []byte(current.content), 0o700)) //nolint:gosec // G306: an executable entry
		case symlink:
			require.NoError(t, os.Symlink("target"+current.content, path))
		case submodule:
			gitlinks = append(gitlinks, name)
		}
	}
	caller.git("add", "-A")
	if len(gitlinks) > 0 {
		arguments := []string{"update-index", "--add"}
		for _, name := range gitlinks {
			arguments = append(arguments, "--cacheinfo", "160000,"+gitlinkTarget+","+name)
		}
		caller.git(arguments...)
	}
	return caller.git("write-tree")
}

// expectedTotals count entries as B71's bound does: every entry a file, a symlink of its target's
// name's length, a submodule entry without bytes.
func expectedTotals(entries map[string]entry) model.TreeTotals {
	var totals model.TreeTotals
	for _, current := range entries {
		totals.Files++
		switch current.kind {
		case regular, executable:
			totals.Bytes += int64(len(current.content))
		case symlink:
			totals.Bytes += int64(len("target" + current.content))
		case submodule:
			totals.Submodules++
		}
	}
	return totals
}
