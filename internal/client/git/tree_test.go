package git_test

import (
	"context"
	"crypto/sha1" //nolint:gosec // G505: git names its objects by SHA-1
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/internal/units"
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

		parentTotals, err := repositories.WalkUncut(t.Context(), project, parentTree)
		require.NoError(t, err)
		childTotals, err := repositories.WalkUncut(t.Context(), project, childTree)
		require.NoError(t, err)
		difference, err := repositories.DifferenceUncut(t.Context(), project, parentTree, childTree)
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

// repeatedTree writes a tree of levels levels whose every level names the one below 1 000 times:
// a few kilobytes of objects for 1 000^levels files (Codex's review of W8c).
func repeatedTree(t *testing.T, caller *checkout, levels int) string {
	t.Helper()
	below, err := caller.runInput("x", "hash-object", "-w", "--stdin")
	require.NoError(t, err, below)
	mode, kind := "100644", "blob"
	for range levels {
		var entries strings.Builder
		for index := range 1000 {
			fmt.Fprintf(&entries, "%s %s %s\t%04d\n", mode, kind, strings.TrimSpace(below), index)
		}
		below, err = caller.runInput(entries.String(), "mktree")
		require.NoError(t, err, below)
		mode, kind = "040000", "tree"
	}
	return strings.TrimSpace(below)
}

// Both counts stop at B92's bound the moment they pass it (B92). The refusal alone proves
// nothing: subtrees are counted once by id, so even a count that went on would read only a few
// objects and finish fast. So each tree here is poisoned past the bound with an id the repository
// lacks: a count that read on would fail on it instead of answering the refusal. Two trees: one
// whose first subtree expands to 10^12 files, followed by a missing subtree; and a flat one of
// 10,001 leaves directly followed by a missing blob, which pins the stop to the leaf that passes
// the bound, not to the end of the subtree it is in. The 2-minute context turns a broken cache of
// subtrees (which would make the uncut walks read some 10^9 objects) into this test's failure.
func TestACountStopsAtTheBound(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	huge := repeatedTree(t, caller, 4)
	caller.write("a.txt", "a")
	small := caller.tree()
	caller.git("push", "--quiet", repositories.Path(project), caller.commit(huge)+":refs/bases/huge", caller.commit(small)+":refs/bases/small")
	missing := strings.Repeat("e", 40) // no object of the repository
	blob := strings.TrimSpace(caller.git("rev-parse", small+":a.txt"))
	deep := rawTree(t, caller, repositories.Path(project), func(add func(mode, name, id string)) {
		add("40000", "a", huge)    // read first: past the bound on its own
		add("40000", "z", missing) // read only by a count that went on
	})
	flat := rawTree(t, caller, repositories.Path(project), func(add func(mode, name, id string)) {
		for index := range 10001 { // one past the bound
			add("100644", fmt.Sprintf("%05d", index), blob)
		}
		add("100644", "z", missing) // read only by a count that went on past the leaf at the bound
	})
	bounds := model.TreeBounds{MaximumFiles: 10000, MaximumBytes: 1 << 30}
	refusal := model.ErrWorkspaceTooLarge.Error() + ": more than 10000 files, at most 10000 files of 1073741824 bytes"
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	for name, poisoned := range map[string]string{"deep": deep, "flat": flat} {
		_, err := repositories.WalkUncut(ctx, project, poisoned)
		require.ErrorContains(t, err, missing+" missing", "%s: the poison works: a walk of the whole tree reads it", name)
		_, err = repositories.DifferenceUncut(ctx, project, small, poisoned)
		require.ErrorContains(t, err, missing+" missing", "%s: the poison works: a difference of the whole tree reads it", name)
		_, err = repositories.Walk(ctx, project, poisoned, bounds)
		require.EqualError(t, err, refusal, "%s: the walk stopped at the bound, before the poison", name)
		_, err = repositories.Difference(ctx, project, small, poisoned, bounds)
		require.EqualError(t, err, refusal, "%s: the difference stopped at the bound, before the poison", name)
	}
}

// rawTree writes a tree object of entries ("<mode> <name>" and an object id each, in git's order)
// into repository as it is, and answers its id: a tree git's own commands would not write.
func rawTree(t *testing.T, caller *checkout, repository string, entries func(add func(mode, name, id string))) string {
	t.Helper()
	var content strings.Builder
	entries(func(mode, name, id string) {
		binary, err := hex.DecodeString(id)
		require.NoError(t, err)
		content.WriteString(mode + " " + name + "\x00")
		content.Write(binary)
	})
	id, err := caller.runInput(content.String(), "-C", repository, "hash-object", "-w", "-t", "tree", "--literally", "--stdin")
	require.NoError(t, err, id)
	return strings.TrimSpace(id)
}

// allocatedDuring answers the bytes the process allocated while count ran.
func allocatedDuring(count func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	count()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// One flat tree of a million entries is a pack of a few megabytes: the counts stream it and stop
// at the bound, in memory that does not grow with the tree (review of W8c: the difference
// allocated 877 MiB for 3 million entries). A listing larger than the bounds allow is refused from
// its header, and a tree of more entries than the bounds allow while it is read.
func TestAWideTreeIsRefusedInBoundedMemory(t *testing.T) { //nolint:paralleltest // the process's allocations measure this test alone only while no other test runs
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	repository := repositories.Path(project)
	caller := newCheckout(t)
	blob, err := caller.runInput("x", "-C", repository, "hash-object", "-w", "--stdin")
	require.NoError(t, err, blob)
	blob = strings.TrimSpace(blob)
	small := rawTree(t, caller, repository, func(add func(mode, name, id string)) { add("100644", "a", blob) })
	wide := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		for index := range 1_000_000 {
			add("100644", fmt.Sprintf("%07d", index), blob)
		}
	})
	emptyDirectories := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		for index := range 3000 {
			add("40000", fmt.Sprintf("%04d", index), "4b825dc642cb6eb9a060e54bf8d69288fbee4904")
		}
	})
	production := model.TreeBounds{MaximumFiles: 200_000, MaximumBytes: 2 << 30}

	for name, count := range map[string]func() error{
		"difference": func() error {
			_, err := repositories.Difference(t.Context(), project, small, wide, production)
			return err
		},
		"walk": func() error {
			_, err := repositories.Walk(t.Context(), project, wide, production)
			return err
		},
	} {
		allocated := allocatedDuring(func() { err = count() })
		require.EqualError(t, err, production.Cut(model.TreeTotals{Files: 200_001}).Error(), name)
		t.Logf("%s allocated %d bytes", name, allocated)
		require.Less(t, allocated, uint64(4<<20), "%s: a million entries cost no more memory than a few", name)
	}

	// 3 000 empty directories are no files but more entries than 1 000 files allow
	thousand := model.TreeBounds{MaximumFiles: 1000, MaximumBytes: 2 << 30}
	_, err = repositories.Difference(t.Context(), project, small, emptyDirectories, thousand)
	require.EqualError(t, err, thousand.CutEntries().Error())
	_, err = repositories.Walk(t.Context(), project, emptyDirectories, thousand)
	require.EqualError(t, err, thousand.CutEntries().Error())
	// and their listing is larger than 10 files' entries of the largest valid entry can be
	ten := model.TreeBounds{MaximumFiles: 10, MaximumBytes: 2 << 30}
	_, err = repositories.Walk(t.Context(), project, emptyDirectories, ten)
	require.ErrorContains(t, err, "a directory of ", "refused from the listing's header")
}

// The structural bounds refuse no tree within B71's bounds: 100 000 files with names of 255
// bytes (a 28 MB listing) are counted (review of W8c).
func TestAWideTreeWithinTheBoundsIsCounted(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	repository := repositories.Path(project)
	caller := newCheckout(t)
	blob, err := caller.runInput("x", "-C", repository, "hash-object", "-w", "--stdin")
	require.NoError(t, err, blob)
	wide := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		for index := range 100_000 {
			add("100644", fmt.Sprintf("%06d", index)+strings.Repeat("n", 249), strings.TrimSpace(blob))
		}
	})
	bounds := model.TreeBounds{MaximumFiles: 100_000, MaximumBytes: 100_000}
	totals, err := repositories.Walk(t.Context(), project, wide, bounds)
	require.NoError(t, err)
	require.Equal(t, model.TreeTotals{Files: 100_000, Bytes: 100_000}, totals)
}

// A name no file system takes is refused, read no further than the bound of a name.
func TestALongNameIsRefused(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	blob, err := caller.runInput("x", "-C", repositories.Path(project), "hash-object", "-w", "--stdin")
	require.NoError(t, err, blob)
	long := rawTree(t, caller, repositories.Path(project), func(add func(mode, name, id string)) {
		add("100644", strings.Repeat("n", model.MaximumNameBytes+1), strings.TrimSpace(blob))
	})
	_, err = repositories.Walk(t.Context(), project, long, model.TreeBounds{MaximumFiles: 10, MaximumBytes: 1 << 20})
	require.EqualError(t, err, model.CutName().Error())
}

// A path no workspace can hold is refused at intake (B92): a chain of nested 255-byte names is a
// few kilobytes of objects whose listing grows with the square of its depth (the workspace's own
// test takes 1 500 levels). The walk and the difference stop at the first path over the bound; a subtree counted once is refused again where
// it is named deeper.
func TestALongPathIsRefused(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	repository := repositories.Path(project)
	blob, err := caller.runInput("x", "-C", repository, "hash-object", "-w", "--stdin")
	require.NoError(t, err, blob)
	nest := func(id, mode, name string) string {
		return rawTree(t, caller, repository, func(add func(mode, name, id string)) { add(mode, name, id) })
	}
	name := strings.Repeat("d", model.MaximumNameBytes)
	chain, mode := strings.TrimSpace(blob), "100644"
	for range 20 {
		chain = nest(chain, mode, name)
		mode = "40000"
	}
	// 15 levels of 255 bytes and their slashes: 3 839 bytes, within the bound wherever it is the root.
	within, mode := strings.TrimSpace(blob), "100644"
	for range 15 {
		within = nest(within, mode, name)
		mode = "40000"
	}
	reused := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		add("40000", "a", within)
		add("40000", "b", nest(nest(within, "40000", name), "40000", "c"))
	})
	empty := rawTree(t, caller, repository, func(func(mode, name, id string)) {})
	bounds := model.TreeBounds{MaximumFiles: 10_000, MaximumBytes: 1 << 20}

	for name, tree := range map[string]string{"a chain of 20 names": chain, "a subtree named again deeper": reused} {
		_, err = repositories.Walk(t.Context(), project, tree, bounds)
		require.EqualError(t, err, model.CutPath().Error(), "%s: the walk", name)
		_, err = repositories.Difference(t.Context(), project, empty, tree, bounds)
		require.EqualError(t, err, model.CutPath().Error(), "%s: the difference", name)
	}
	totals, err := repositories.Walk(t.Context(), project, within, bounds)
	require.NoError(t, err)
	require.Equal(t, model.TreeTotals{Files: 1, Bytes: 1}, totals, "a path within the bound is counted")

	// A directory on both sides whose id changes: the difference descends into it with its name's
	// bytes, so 16 levels (4 095 bytes, within the bound at the root) pass it below "shared/".
	sixteen := nest(within, "40000", name)
	_, err = repositories.Walk(t.Context(), project, sixteen, bounds)
	require.NoError(t, err, "16 levels fit at the root")
	before := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		add("40000", "shared", nest(strings.TrimSpace(blob), "100644", "x"))
	})
	after := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		add("40000", "shared", rawTree(t, caller, repository, func(add func(mode, name, id string)) {
			add("40000", name, within)
			add("100644", "x", strings.TrimSpace(blob))
		}))
	})
	_, err = repositories.Difference(t.Context(), project, before, after, bounds)
	require.EqualError(t, err, model.CutPath().Error(), "a changed directory's name counts in the paths below it")
}

// A path of exactly 4096 bytes is within the bound wherever it is counted: ending in an empty
// directory, it passes when its subtree is counted first and again where the counted subtree is
// named at the same depth (review of W9a A1: the height of an empty directory counted a slash
// below it).
func TestAPathOfExactlyTheBoundIsCounted(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	repository := repositories.Path(project)
	empty := rawTree(t, caller, repository, func(func(mode, name, id string)) {})
	// p/ (2 bytes), 15 names of 255 bytes each with its slash (3 840), an empty directory of 254:
	// 4 096 bytes.
	chain := rawTree(t, caller, repository, func(add func(mode, name, id string)) { add("40000", strings.Repeat("e", 254), empty) })
	for range 15 {
		inner := chain
		chain = rawTree(t, caller, repository, func(add func(mode, name, id string)) { add("40000", strings.Repeat("d", 255), inner) })
	}
	tree := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		add("40000", "p", chain)
		add("40000", "q", chain)
	})
	bounds := model.TreeBounds{MaximumFiles: 10_000, MaximumBytes: 1 << 20}

	_, err := repositories.Walk(t.Context(), project, tree, bounds)
	require.NoError(t, err, "the walk")
	_, err = repositories.Difference(t.Context(), project, empty, tree, bounds)
	require.NoError(t, err, "the difference")

	// Two sibling empty directories at the boundary: the second names the empty tree counted for
	// the first, and its own name was checked where it is named.
	siblings := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		add("40000", strings.Repeat("e", 253)+"1", empty)
		add("40000", strings.Repeat("e", 253)+"2", empty)
	})
	for range 15 {
		inner := siblings
		siblings = rawTree(t, caller, repository, func(add func(mode, name, id string)) { add("40000", strings.Repeat("d", 255), inner) })
	}
	siblingTree := rawTree(t, caller, repository, func(add func(mode, name, id string)) { add("40000", "p", siblings) })
	_, err = repositories.Walk(t.Context(), project, siblingTree, bounds)
	require.NoError(t, err, "the walk, sibling empty directories")
	_, err = repositories.Difference(t.Context(), project, empty, siblingTree, bounds)
	require.NoError(t, err, "the difference, sibling empty directories")

	longer := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		add("40000", "p", chain)
		add("40000", "qq", chain)
	})
	_, err = repositories.Walk(t.Context(), project, longer, bounds)
	require.EqualError(t, err, model.CutPath().Error(), "one byte more, named again, is over")
	_, err = repositories.Difference(t.Context(), project, empty, longer, bounds)
	require.EqualError(t, err, model.CutPath().Error())
}

// Git stores a repeated subtree once, a workspace holds each of its names: a tree of 10 levels whose
// every directory names one empty-ended subtree twice is 11 tree objects but 2 046 directories, and
// is refused at MaximumEntries 200 by the walk and the difference (review of W9a A1).
func TestRepeatedSubtreesCountEveryName(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	repository := repositories.Path(project)
	empty := rawTree(t, caller, repository, func(func(mode, name, id string)) {})
	doubled := func(levels int) string {
		tree := empty
		for range levels {
			inner := tree
			tree = rawTree(t, caller, repository, func(add func(mode, name, id string)) {
				add("40000", "a", inner)
				add("40000", "b", inner)
			})
		}
		return tree
	}
	bounds := model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 20}

	_, err := repositories.Walk(t.Context(), project, doubled(10), bounds)
	require.EqualError(t, err, bounds.CutEntries().Error(), "the walk")
	_, err = repositories.Difference(t.Context(), project, empty, doubled(10), bounds)
	require.EqualError(t, err, bounds.CutEntries().Error(), "the difference")

	_, err = repositories.Walk(t.Context(), project, doubled(6), bounds) // 126 directories
	require.NoError(t, err, "within the bound")
	_, err = repositories.Difference(t.Context(), project, empty, doubled(6), bounds)
	require.NoError(t, err)
}

// A count whose context ends while git answers ends at once, with every git process and every
// goroutine of it gone (review of W8c: the batch reader deadlocked on cancellation).
func TestACountEndsWithItsContextAndLeavesNothing(t *testing.T) { //nolint:paralleltest // goleak needs the package's other tests not running
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	scratch := t.TempDir()
	leaders, waiting, never := filepath.Join(scratch, "leaders"), filepath.Join(scratch, "waiting"), filepath.Join(scratch, "never")
	program := filepath.Join(scratch, "git")
	require.NoError(t, syscall.Mkfifo(never, 0o600))
	// a git that records each cat-file's pid and answers no more than 100 requests: at the 101st
	// its reading subshell says so and then opens a pipe nobody ever writes, without a fork, so
	// only a kill of the whole group ends the count, which never finishes
	script := "#!/bin/sh\ncase \" $* \" in *\" cat-file \"*) echo $$ >> " + leaders + ";; esac\nasked=0\n" +
		"while IFS= read -r request; do\n    asked=$((asked + 1))\n" +
		"    [ \"$asked\" -le 100 ] || { echo waiting >> " + waiting + "; read -r _ < " + never + "; }\n" +
		"    printf '%s\\n' \"$request\"\ndone | git \"$@\"\n"
	testprocess.WriteExecutable(t, program, script)
	groups := map[int]int{} // each recorded cat-file's pid and its process group
	t.Cleanup(func() {
		if t.Failed() { // a failed check leaves nothing of this test's git behind, and nothing else is touched
			killOwnGroups(t, groups, program)
		}
	})
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: t.TempDir(), MaximumPackBytes: 64 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	repository := repositories.Path(project)
	caller := newCheckout(t)
	// 100 000 distinct blobs, so the count asks for 100 000 sizes
	var stream strings.Builder
	ids := make([]string, 100_000)
	for index := range ids {
		content := strconv.Itoa(index)
		fmt.Fprintf(&stream, "blob\ndata %d\n%s\n", len(content), content)
		sum := sha1.Sum(fmt.Appendf(nil, "blob %d\x00%s", len(content), content)) //nolint:gosec // G401: git's object id
		ids[index] = hex.EncodeToString(sum[:])
	}
	output, err := caller.runInput(stream.String(), "-C", repository, "fast-import", "--quiet")
	require.NoError(t, err, output)
	flat := rawTree(t, caller, repository, func(add func(mode, name, id string)) {
		for index, id := range ids {
			add("100644", fmt.Sprintf("%06d", index), id)
		}
	})
	small := rawTree(t, caller, repository, func(add func(mode, name, id string)) { add("100644", "a", ids[0]) })
	unbounded := model.TreeBounds{MaximumFiles: 1 << 40, MaximumBytes: 1 << 40}

	for name, count := range map[string]func(ctx context.Context) error{
		"walk": func(ctx context.Context) error {
			_, err := repositories.Walk(ctx, project, flat, unbounded)
			return err
		},
		"difference": func(ctx context.Context) error {
			_, err := repositories.Difference(ctx, project, small, flat, unbounded)
			return err
		},
	} {
		require.NoError(t, os.WriteFile(waiting, nil, 0o600))
		ctx, cancel := context.WithCancel(t.Context())
		ended := make(chan error, 1)
		go func() { ended <- count(ctx) }()
		// The context ends once the count waits for git, not after a fixed time: a timer measured a
		// stalled host, and the whole count took about as long as the timer's bound.
		require.Eventually(t, func() bool { return linesOf(t, waiting) > 0 }, time.Minute, 5*time.Millisecond, "%s waits for git", name)
		recordGroups(t, leaders, groups) // every cat-file of the count runs while it waits
		cancel()
		select {
		case err := <-ended:
			require.ErrorIs(t, err, context.Canceled, name)
		case <-time.After(time.Minute):
			require.FailNow(t, "the count did not end", name)
		}
		// os/exec's WaitDelay kills git's leader alone: only the count's kill of the whole group
		// ends the waiting subshell
		require.Eventually(t, func() bool { return groupsGone(groups) }, 10*time.Second, 10*time.Millisecond, "%s leaves no process of its git", name)
	}

	// a tree entry that names a blob leaves that blob's answer unread: closing the reader
	// still ends git and every goroutine
	misnamed := rawTree(t, caller, repository, func(add func(mode, name, id string)) { add("40000", "a", ids[1]) })
	_, err = repositories.Difference(t.Context(), project, small, misnamed, unbounded)
	require.ErrorContains(t, err, "is a blob where a tree is named")
}

// linesOf counts the lines the git of the test wrote to path so far.
func linesOf(t *testing.T, path string) int {
	t.Helper()
	written, err := os.ReadFile(path) //nolint:gosec // G304: the test's own temporary file
	require.NoError(t, err)
	return strings.Count(string(written), "\n")
}

// recordGroups adds the process group of each pid in path that groups lacks; each of them runs.
func recordGroups(t *testing.T, path string, groups map[int]int) {
	t.Helper()
	written, err := os.ReadFile(path) //nolint:gosec // G304: the test's own temporary file
	require.NoError(t, err)
	for _, field := range strings.Fields(string(written)) {
		pid, err := strconv.Atoi(field)
		require.NoError(t, err)
		if _, known := groups[pid]; known {
			continue
		}
		group, err := syscall.Getpgid(pid)
		require.NoError(t, err, "the process group of the cat-file %d", pid)
		groups[pid] = group
	}
}

// groupsGone tells whether every recorded process group has ended.
func groupsGone(groups map[int]int) bool {
	for _, group := range groups {
		if !testprocess.GroupGone(group) {
			return false
		}
	}
	return true
}

// killOwnGroups kills each recorded process group that still holds a process of program, the
// test's own script: a group whose id another process took since is left alone.
func killOwnGroups(t *testing.T, groups map[int]int, program string) {
	t.Helper()
	listing, err := exec.CommandContext(context.WithoutCancel(t.Context()), "ps", "-A", "-o", "pgid=,args=").Output()
	if err != nil {
		t.Logf("no process list, nothing killed: %v", err)
		return
	}
	for _, group := range groups {
		for line := range strings.Lines(string(listing)) {
			fields := strings.Fields(line)
			if len(fields) > 1 && fields[0] == strconv.Itoa(group) && strings.Contains(line, program) {
				_ = syscall.Kill(-group, syscall.SIGKILL)
				break
			}
		}
	}
}

// A tree object larger than the bounds allow is refused from its size, before git is ever asked
// for its contents: `contents` inflates the whole object in git's memory before it writes a byte
// (review of W8c: 180 MB of git for a 170 MB listing).
func TestAnOversizedTreeObjectIsNeverInflated(t *testing.T) {
	t.Parallel()
	requests := filepath.Join(t.TempDir(), "requests")
	program := filepath.Join(t.TempDir(), "git")
	// a git that records each line it reads on standard input (cat-file's requests) before git
	// reads it: the record is complete once git answered, whenever the reader then kills the
	// process group. (A tee may forward a line first and be killed before it writes its file.)
	script := "#!/bin/sh\nwhile IFS= read -r request; do\n    printf '%s\\n' \"$request\" >> " + requests + "\n" +
		"    printf '%s\\n' \"$request\"\ndone | git \"$@\"\n"
	testprocess.WriteExecutable(t, program, script)
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	blob, err := caller.runInput("x", "-C", repositories.Path(project), "hash-object", "-w", "--stdin")
	require.NoError(t, err, blob)
	small := model.TreeBounds{MaximumFiles: 2, MaximumBytes: 1 << 20} // 4 entries: at most 1 180 bytes
	oversized := rawTree(t, caller, repositories.Path(project), func(add func(mode, name, id string)) {
		for index := range 10 {
			add("100644", fmt.Sprintf("%02d", index)+strings.Repeat("n", 200), strings.TrimSpace(blob))
		}
	})

	_, err = repositories.Walk(t.Context(), project, oversized, small)

	require.ErrorContains(t, err, "a directory of ")
	asked, err := os.ReadFile(requests) //nolint:gosec // G304: the test's own temporary file
	require.NoError(t, err)
	require.Contains(t, string(asked), "info "+oversized)
	require.NotContains(t, string(asked), "contents "+oversized, "git never inflates it")
}

// A read of the repository's objects whose caller cancels it while git answers ends with
// context.Canceled beside the read that then fails on the killed git's pipe, wherever the cancel
// cuts the answer: in an object's header, in a tree's entries, in a blob's content, in the
// listing of a tree. The readers drop only their own kill of git, never a caller's cancel, and a
// listing that fails on its own (a malformed record, a visitor's refusal) while its caller waits
// does not end as a cancel.
func TestACancelledReadEndsWithTheCancel(t *testing.T) {
	t.Parallel()
	scratch := t.TempDir()
	answered, asked, never := filepath.Join(scratch, "answered"), filepath.Join(scratch, "asked"), filepath.Join(scratch, "never")
	malformed, program := filepath.Join(scratch, "malformed"), filepath.Join(scratch, "git")
	require.NoError(t, syscall.Mkfifo(never, 0o600))
	// a cat-file or ls-tree that passes the first bytes of git's answer as the file answered says,
	// each at once (head may hold them in its buffer), notes that, and then opens a pipe nobody
	// writes: only the kill of its group ends it, or the cleanup's open of the pipe's other end;
	// every other call is git's own; with the file malformed, an ls-tree answers a record over the
	// bound and waits the same way
	script := "#!/bin/sh\ncase \" $* \" in\n*\" ls-tree \"*)\n" +
		"    [ -e " + malformed + " ] && { head -c 9000 /dev/zero | tr '\\0' x; read -r _ < " + never + "; exit; }\n    ;;\nesac\n" +
		"case \" $* \" in\n*\" cat-file \"*|*\" ls-tree \"*)\n" +
		"    git \"$@\" | { dd bs=1 count=\"$(cat " + answered + ")\" 2>/dev/null; : > " + asked + "; read -r _ < " + never + "; }\n    exit\n    ;;\nesac\nexec git \"$@\"\n"
	testprocess.WriteExecutable(t, program, script)
	t.Cleanup(func() { // a reader the kill missed (a failed check) ends with the test
		for range 100 {
			writer, err := os.OpenFile(never, os.O_WRONLY|syscall.O_NONBLOCK, 0) //nolint:gosec // G304: the test's own pipe
			if err != nil {
				return // no reader left
			}
			_ = writer.Close()
		}
	})
	repositories, err := git.New(&git.Options{Runner: process.Exec{}, Program: program, DataDirectory: t.TempDir(), MaximumPackBytes: 1 << 20})
	require.NoError(t, err)
	require.NoError(t, repositories.Prepare())
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	path := repositories.Path(project)
	blob, err := caller.runInput(strings.Repeat("x", 10_000), "-C", path, "hash-object", "-w", "--stdin")
	require.NoError(t, err, blob)
	blob = strings.TrimSpace(blob)
	// 1 000 entries of one blob: the blobs' reader is asked one size, the trees' reader streams
	// some 35 KB of entries
	wide := rawTree(t, caller, path, func(add func(mode, name, id string)) {
		for index := range 1_000 {
			add("100644", fmt.Sprintf("%06d", index), blob)
		}
	})
	other := rawTree(t, caller, path, func(add func(mode, name, id string)) { add("100644", "b", blob) })
	unbounded := model.TreeBounds{MaximumFiles: 1 << 40, MaximumBytes: 1 << 40}

	for _, read := range []struct {
		name     string
		answered int // the bytes of git's answer that come through before it waits
		read     func(ctx context.Context) error
	}{
		{"a walk in a header", 1, func(ctx context.Context) error {
			_, err := repositories.Walk(ctx, project, wide, unbounded)
			return err
		}},
		{"a walk in a tree's entries", 4_000, func(ctx context.Context) error {
			_, err := repositories.Walk(ctx, project, wide, unbounded)
			return err
		}},
		{"a difference in a header", 1, func(ctx context.Context) error {
			_, err := repositories.Difference(ctx, project, other, wide, unbounded)
			return err
		}},
		{"the blobs in a blob's content", 2_000, func(ctx context.Context) error {
			return repositories.Tree(project, wide).Blobs(ctx, []string{blob}, 100, func(string, []byte, bool) error { return nil })
		}},
		{"the listing in a record", 1_000, func(ctx context.Context) error {
			return repositories.Tree(project, wide).Entries(ctx, func(units.Entry) error { return nil })
		}},
	} {
		require.NoError(t, os.WriteFile(answered, []byte(strconv.Itoa(read.answered)), 0o600), read.name)
		require.NoError(t, os.RemoveAll(asked), read.name) // the file of the read before
		ctx, cancel := context.WithCancel(t.Context())
		ended := make(chan error, 1)
		go func() { ended <- read.read(ctx) }()
		require.Eventually(t, func() bool {
			_, err := os.Stat(asked)
			return err == nil
		}, time.Minute, 5*time.Millisecond, "%s waits for git", read.name)
		cancel()

		select {
		case err := <-ended:
			require.ErrorIs(t, err, context.Canceled, read.name)
			require.ErrorContains(t, err, "EOF", "%s keeps the read's failure", read.name)
		case <-time.After(time.Minute):
			require.FailNow(t, "the read did not end", read.name)
		}
	}

	// a record over the bound while the caller still waits: the listing's own kill of git after
	// the failed read is no cancel of the caller's
	require.NoError(t, os.WriteFile(malformed, nil, 0o600))
	ended := make(chan error, 1)
	go func() {
		ended <- repositories.Tree(project, wide).Entries(t.Context(), func(units.Entry) error { return nil })
	}()
	select {
	case err := <-ended:
		require.ErrorContains(t, err, "a record over")
		require.NotErrorIs(t, err, context.Canceled, "the listing's own kill")
	case <-time.After(time.Minute):
		require.FailNow(t, "the malformed listing did not end")
	}

	// a visitor that refuses an entry while the caller still waits: its error comes back, the
	// listing's own kill of git is no cancel of the caller's
	require.NoError(t, os.Remove(malformed))
	require.NoError(t, os.WriteFile(answered, []byte("1000"), 0o600)) // a few records, then git waits
	refused := errors.New("the visitor refuses the entry")
	go func() {
		ended <- repositories.Tree(project, wide).Entries(t.Context(), func(units.Entry) error { return refused })
	}()
	select {
	case err := <-ended:
		require.ErrorIs(t, err, refused)
		require.NotErrorIs(t, err, context.Canceled, "the listing's own kill")
	case <-time.After(time.Minute):
		require.FailNow(t, "the refused listing did not end")
	}
}
