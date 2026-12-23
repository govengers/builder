package snapshot_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/snapshot"
)

func TestTakeRecordsTheWorkingTree(t *testing.T) {
	repository := newRepository(t)
	repository.write("kept.txt", "kept\n")
	repository.write("changed.txt", "before\n")
	repository.write("deleted.txt", "gone soon\n")
	repository.write(".gitignore", "*.log\n")
	repository.commitAll("first")

	repository.write("changed.txt", "after\n")
	repository.remove("deleted.txt")
	repository.write("untracked/new.txt", "new\n")
	repository.write("debug.log", "ignored\n")

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, []string{".gitignore", "changed.txt", "kept.txt", "untracked/new.txt"}, repository.treeFiles(taken.Tree))
	require.Equal(t, "after\n", repository.show(taken.Commit, "changed.txt"))
	require.Equal(t, taken.Tree, repository.git("rev-parse", taken.Commit+"^{tree}"))
	require.Empty(t, repository.git("rev-list", "--parents", "-n", "1", taken.Commit)[len(taken.Commit):], "a snapshot has no parent")
}

func TestTakeFollowsTheWorkingTreeNotTheStagedState(t *testing.T) {
	repository := newRepository(t)
	repository.write("file.txt", "committed\n")
	repository.commitAll("first")

	repository.write("file.txt", "staged\n")
	repository.git("add", "file.txt")
	repository.write("file.txt", "committed\n")
	repository.write("staged-then-removed.txt", "x\n")
	repository.git("add", "staged-then-removed.txt")
	repository.remove("staged-then-removed.txt")

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, "committed\n", repository.show(taken.Commit, "file.txt"))
	require.Equal(t, []string{"file.txt"}, repository.treeFiles(taken.Tree))
	require.Equal(t, repository.git("rev-parse", "HEAD^{tree}"), taken.Tree)
}

func TestTakeLeavesHeadIndexAndWorkingTreeUntouched(t *testing.T) {
	repository := newRepository(t)
	repository.write("file.txt", "one\n")
	repository.write("other.txt", "two\n")
	repository.commitAll("first")
	repository.write("file.txt", "staged\n")
	repository.git("add", "file.txt")
	repository.write("file.txt", "working\n")
	repository.write("untracked.txt", "untracked\n")
	repository.remove("other.txt")

	indexPath := filepath.Join(repository.root, ".git", "index")
	indexBefore := readFile(t, indexPath)
	headBefore := repository.git("rev-parse", "HEAD")
	refsBefore := repository.git("for-each-ref")
	statusBefore := repository.git("status", "--porcelain=v2", "--untracked-files=all")

	_, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, indexBefore, readFile(t, indexPath), "the caller's index is byte-identical")
	require.Equal(t, headBefore, repository.git("rev-parse", "HEAD"))
	require.Equal(t, refsBefore, repository.git("for-each-ref"))
	require.Equal(t, statusBefore, repository.git("status", "--porcelain=v2", "--untracked-files=all"))
	require.Equal(t, "working\n", string(readFile(t, filepath.Join(repository.root, "file.txt"))))
	require.NoFileExists(t, filepath.Join(repository.root, "other.txt"))
}

// TestTakeWritesPOfTByteForByte pins B67's recipe: the server writes the same bytes for P(T).
func TestTakeWritesPOfTByteForByte(t *testing.T) {
	repository := newRepository(t)
	repository.git("config", "commit.gpgSign", "true")
	repository.git("config", "i18n.commitEncoding", "ISO-8859-1")
	repository.write("file.txt", "x\n")
	repository.git("-c", "commit.gpgSign=false", "commit", "-q", "--allow-empty", "-m", "ordinary")

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	want := "tree " + taken.Tree + "\n" +
		"author builder <snapshot@builder.invalid> 946684800 +0000\n" +
		"committer builder <snapshot@builder.invalid> 946684800 +0000\n" +
		"\n" +
		"builder snapshot"
	require.Equal(t, want, repository.git("cat-file", "commit", taken.Commit))
	require.Equal(t, want+"\n", string(snapshot.CommitObject(taken.Tree, "")))
	require.True(t, snapshot.IsSnapshotOf(snapshot.CommitObject(taken.Tree, "")))
	require.False(t, snapshot.IsSnapshotOf([]byte(repository.git("cat-file", "commit", "HEAD")+"\n")), "an ordinary commit is no snapshot")
}

func TestTakeGivesEqualTreesEqualCommits(t *testing.T) {
	first := newRepository(t)
	first.write("a.txt", "a\n")
	first.commitAll("history of the first")
	first.write("b.txt", "b\n")

	second := newRepository(t)
	second.write("b.txt", "b\n")
	second.commitAll("other history")
	second.write("a.txt", "a\n")

	fromFirst, err := snapshot.Take(t.Context(), first.root)
	require.NoError(t, err)
	again, err := snapshot.Take(t.Context(), first.root)
	require.NoError(t, err)
	fromSecond, err := snapshot.Take(t.Context(), second.root)
	require.NoError(t, err)

	require.Equal(t, fromFirst, again)
	require.Equal(t, fromFirst, fromSecond, "history and staging do not change the snapshot")
}

func TestTakeWorksWithoutCommits(t *testing.T) {
	repository := newRepository(t)
	repository.write("first.txt", "first\n")
	repository.write("staged.txt", "staged\n")
	repository.git("add", "staged.txt")

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, []string{"first.txt", "staged.txt"}, repository.treeFiles(taken.Tree))
	require.Empty(t, repository.git("for-each-ref"), "no ref was created")
}

func TestTakeWorksFromASubdirectory(t *testing.T) {
	repository := newRepository(t)
	repository.write("top.txt", "top\n")
	repository.write("nested/inner.txt", "inner\n")
	repository.commitAll("first")
	repository.write("top.txt", "changed at the top\n")

	taken, err := snapshot.Take(t.Context(), filepath.Join(repository.root, "nested"))
	require.NoError(t, err)

	require.Equal(t, "changed at the top\n", repository.show(taken.Commit, "top.txt"))
}

func TestTakeWorksInALinkedWorktree(t *testing.T) {
	repository := newRepository(t)
	repository.write("file.txt", "main\n")
	repository.commitAll("first")
	linked := filepath.Join(t.TempDir(), "linked")
	repository.git("worktree", "add", "-q", "-b", "side", linked)
	linkedRepository := gitRepository{t: t, root: linked}
	linkedRepository.write("file.txt", "linked\n")
	linkedRepository.write("added.txt", "added\n")
	mainIndex := readFile(t, filepath.Join(repository.root, ".git", "index"))

	taken, err := snapshot.Take(t.Context(), linked)
	require.NoError(t, err)

	require.Equal(t, "linked\n", repository.show(taken.Commit, "file.txt"))
	require.Equal(t, []string{"added.txt", "file.txt"}, repository.treeFiles(taken.Tree))
	require.Equal(t, mainIndex, readFile(t, filepath.Join(repository.root, ".git", "index")))
	require.Equal(t, " M file.txt\n?? added.txt", linkedRepository.git("status", "--porcelain"))
}

func TestTakeWorksWithAnUnresolvedConflict(t *testing.T) {
	repository := newRepository(t)
	repository.write("file.txt", "base\n")
	repository.commitAll("base")
	repository.git("checkout", "-q", "-b", "other")
	repository.write("file.txt", "other\n")
	repository.commitAll("other")
	repository.git("checkout", "-q", "-")
	repository.write("file.txt", "mine\n")
	repository.commitAll("mine")
	require.Error(t, exec.CommandContext(t.Context(), "git", "-C", repository.root, "merge", "-q", "other").Run(), "the merge conflicts")

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Contains(t, repository.show(taken.Commit, "file.txt"), "<<<<<<<", "the working tree as it is, markers included")
}

func TestTakeRefusesSubmodules(t *testing.T) {
	testCases := []struct {
		name    string
		prepare func(repository gitRepository)
	}{
		{
			name: "a committed submodule that is not checked out",
			prepare: func(repository gitRepository) {
				require.NoError(repository.t, os.MkdirAll(filepath.Join(repository.root, "vendor", "library"), 0o750))
				repository.git("update-index", "--add", "--cacheinfo", "160000,"+strings.Repeat("a", 40)+",vendor/library")
				repository.git("commit", "-q", "-m", "submodule")
			},
		},
		{
			name: "an embedded repository in the working tree",
			prepare: func(repository gitRepository) {
				embedded := newRepositoryAt(repository.t, filepath.Join(repository.root, "embedded"))
				embedded.write("inner.txt", "inner\n")
				embedded.commitAll("inner")
			},
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			repository := newRepository(t)
			repository.write("file.txt", "x\n")
			repository.commitAll("first")
			testCase.prepare(repository)

			_, err := snapshot.Take(t.Context(), repository.root)

			require.ErrorIs(t, err, snapshot.ErrSubmodule)
		})
	}
}

func TestTakeRefusesADirectoryOutsideARepository(t *testing.T) {
	isolateGit(t)

	_, err := snapshot.Take(t.Context(), t.TempDir())

	require.ErrorContains(t, err, "is not inside the working tree of a git repository")
}

func TestTakeSeesARacilyCleanChange(t *testing.T) {
	repository := newRepository(t)
	repository.write("a", "aaaa\n")
	repository.commitAll("first")
	// The racy-git case: the file changed within the time stamp of the index that staged it, its
	// size stayed. Only the index's own time stamp tells git to look at the content.
	past := time.Now().Add(-time.Hour).Truncate(time.Second)
	file := filepath.Join(repository.root, "a")
	require.NoError(t, os.Chtimes(file, past, past))
	repository.git("add", "a")
	repository.write("a", "bbbb\n")
	require.NoError(t, os.Chtimes(file, past, past))
	require.NoError(t, os.Chtimes(filepath.Join(repository.root, ".git", "index"), past, past))

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, "bbbb\n", repository.show(taken.Commit, "a"))
}

func TestTakeSeesFilesTheCallerHidFromGit(t *testing.T) {
	testCases := []struct {
		name string
		flag string
	}{
		{name: "assume-unchanged", flag: "--assume-unchanged"},
		{name: "skip-worktree", flag: "--skip-worktree"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			repository := newRepository(t)
			repository.write("hidden.txt", "committed\n")
			repository.commitAll("first")
			repository.git("update-index", testCase.flag, "hidden.txt")
			repository.write("hidden.txt", "changed in the working tree\n")
			indexBefore := readFile(t, filepath.Join(repository.root, ".git", "index"))

			taken, err := snapshot.Take(t.Context(), repository.root)
			require.NoError(t, err)

			require.Equal(t, "changed in the working tree\n", repository.show(taken.Commit, "hidden.txt"))
			require.Equal(t, indexBefore, readFile(t, filepath.Join(repository.root, ".git", "index")), "the caller's flags stay set")
		})
	}
}

func TestTakeKeepsWhatASparseCheckoutLeftOut(t *testing.T) {
	repository := newRepository(t)
	repository.write("kept/file.txt", "kept\n")
	repository.write("left-out/file.txt", "left out\n")
	repository.commitAll("first")
	repository.git("sparse-checkout", "set", "--no-cone", "/kept/")
	require.NoFileExists(t, filepath.Join(repository.root, "left-out", "file.txt"))

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, "left out\n", repository.show(taken.Commit, "left-out/file.txt"), "absent by sparseness is not deleted")
}

func TestTakeHoldsAnEditOutsideTheSparseCone(t *testing.T) {
	repository := newRepository(t)
	repository.write("kept/file.txt", "kept\n")
	repository.write("outside/edited.txt", "committed\n")
	repository.write("outside/absent.txt", "absent\n")
	repository.commitAll("first")
	repository.git("sparse-checkout", "set", "--no-cone", "/kept/")
	repository.write("outside/edited.txt", "edited outside the cone\n") // materialised by hand

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, "edited outside the cone\n", repository.show(taken.Commit, "outside/edited.txt"))
	require.Equal(t, "absent\n", repository.show(taken.Commit, "outside/absent.txt"), "a path absent by sparseness keeps HEAD's content")
}

func TestTakeWritesNothingIntoTheCallersGitDirectory(t *testing.T) {
	repository := newRepository(t)
	repository.git("config", "core.splitIndex", "true")
	repository.git("config", "splitIndex.maxPercentChange", "0") // every index write writes a new shared index
	repository.write("file.txt", "committed\n")
	repository.commitAll("first")
	marker := filepath.Join(t.TempDir(), "hook-ran")
	hook := filepath.Join(repository.root, ".git", "hooks", "post-index-change")
	require.NoError(t, os.WriteFile(hook, []byte("#!/bin/sh\ntouch '"+marker+"'\n"), 0o700)) //nolint:gosec // G306: a hook must be executable
	repository.write("file.txt", "changed\n")
	entriesBefore := gitDirectoryEntries(t, repository.root)

	_, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.NoFileExists(t, marker, "no hook of the caller ran")
	require.Equal(t, entriesBefore, gitDirectoryEntries(t, repository.root), "no shared index or other file was added")
}

func TestTakeWorksInADirectoryWithALineBreak(t *testing.T) {
	isolateGit(t)
	repository := newRepositoryAt(t, filepath.Join(t.TempDir(), "line\nbreak"))
	repository.write("file.txt", "x\n")
	repository.commitAll("first")
	repository.write("new.txt", "new\n")

	taken, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)

	require.Equal(t, []string{"file.txt", "new.txt"}, repository.treeFiles(taken.Tree))
}

type gitRepository struct {
	t    *testing.T
	root string
}

func newRepository(t *testing.T) gitRepository {
	t.Helper()
	isolateGit(t)
	return newRepositoryAt(t, t.TempDir())
}

func newRepositoryAt(t *testing.T, root string) gitRepository {
	t.Helper()
	require.NoError(t, os.MkdirAll(root, 0o750))
	repository := gitRepository{t: t, root: root}
	repository.git("init", "-q", "-b", "main")
	return repository
}

// isolateGit keeps the developer's git configuration out of the test (TST-013).
func isolateGit(t *testing.T) {
	t.Helper()
	configuration := filepath.Join(t.TempDir(), "gitconfig")
	require.NoError(t, os.WriteFile(configuration, []byte("[user]\n\tname = Test\n\temail = test@example.com\n"), 0o600))
	t.Setenv("GIT_CONFIG_GLOBAL", configuration)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
}

func (r gitRepository) git(arguments ...string) string {
	r.t.Helper()
	command := exec.CommandContext(r.t.Context(), "git", append([]string{"-C", r.root}, arguments...)...)
	output, err := command.CombinedOutput()
	require.NoError(r.t, err, "git %v: %s", arguments, output)
	return strings.TrimRight(string(output), "\n")
}

func (r gitRepository) write(path, content string) {
	r.t.Helper()
	absolute := filepath.Join(r.root, path)
	require.NoError(r.t, os.MkdirAll(filepath.Dir(absolute), 0o750))
	require.NoError(r.t, os.WriteFile(absolute, []byte(content), 0o600))
}

func (r gitRepository) remove(path string) {
	r.t.Helper()
	require.NoError(r.t, os.Remove(filepath.Join(r.root, path)))
}

func (r gitRepository) commitAll(message string) {
	r.t.Helper()
	r.git("add", "--all")
	r.git("commit", "-q", "-m", message)
}

func (r gitRepository) treeFiles(tree string) []string {
	r.t.Helper()
	return strings.Split(r.git("ls-tree", "-r", "--name-only", tree), "\n")
}

func (r gitRepository) show(commit, path string) string {
	r.t.Helper()
	command := exec.CommandContext(r.t.Context(), "git", "-C", r.root, "show", commit+":"+path)
	output, err := command.Output()
	require.NoError(r.t, err)
	return string(output)
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	content, err := os.ReadFile(path) //nolint:gosec // G304: a path the test built below its temporary directory
	require.NoError(t, err)
	return content
}

// gitDirectoryEntries lists the top level of the repository's .git directory.
func gitDirectoryEntries(t *testing.T, root string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(root, ".git"))
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestOfCommitSnapshotsTheTreeOfAnEarlierCommit(t *testing.T) {
	repository := newRepository(t)
	repository.write("file", "first")
	repository.git("add", "-A")
	repository.git("commit", "-q", "-m", "first")
	first := repository.git("rev-parse", "HEAD")
	want, err := snapshot.Take(t.Context(), repository.root)
	require.NoError(t, err)
	repository.write("file", "second")
	repository.git("commit", "-q", "-a", "-m", "second")
	repository.git("replace", first, "HEAD")

	taken, err := snapshot.OfCommit(t.Context(), repository.root, first)

	require.NoError(t, err)
	require.Equal(t, want, taken, "the snapshot the working tree gave at that commit, replace refs ignored")
}

func TestOfCommitRefusesWhatItCannotSnapshot(t *testing.T) {
	repository := newRepository(t)
	repository.write("file", "content")
	repository.git("add", "-A")
	repository.git("commit", "-q", "-m", "first")

	_, err := snapshot.OfCommit(t.Context(), repository.root, strings.Repeat("e", 40))
	require.ErrorIs(t, err, snapshot.ErrNoCommit)

	repository.git("update-index", "--add", "--cacheinfo", "160000,"+repository.git("rev-parse", "HEAD")+",module")
	repository.git("commit", "-q", "-m", "gitlink")

	_, err = snapshot.OfCommit(t.Context(), repository.root, repository.git("rev-parse", "HEAD"))
	require.ErrorIs(t, err, snapshot.ErrSubmodule)
}

func TestOfCommitTakesATreeForNoCommit(t *testing.T) {
	repository := newRepository(t)
	repository.write("file", "staged only")
	repository.git("add", "-A")

	_, err := snapshot.OfCommit(t.Context(), repository.root, repository.git("write-tree"))

	require.ErrorIs(t, err, snapshot.ErrNoCommit)
}

func TestOfCommitReportsAGitThatFails(t *testing.T) {
	repository := newRepository(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := snapshot.OfCommit(ctx, repository.root, "HEAD")

	require.ErrorIs(t, err, context.Canceled)
	require.NotErrorIs(t, err, snapshot.ErrNoCommit)
}

func TestOfCommitNamesWhatAPartialCloneLacks(t *testing.T) {
	origin := newRepository(t)
	origin.git("config", "uploadpack.allowFilter", "true")
	origin.write("file", "first")
	origin.commitAll("first")
	first := origin.git("rev-parse", "HEAD")
	origin.write("file", "second")
	origin.commitAll("second")
	clone := filepath.Join(t.TempDir(), "clone")
	origin.git("clone", "-q", "--filter=blob:none", "file://"+origin.root, clone)

	_, err := snapshot.OfCommit(t.Context(), clone, first)

	require.ErrorIs(t, err, snapshot.ErrIncomplete)
	require.ErrorContains(t, err, "git archive "+first)
}

// A tree whose ten entries are the same subtree, twelve levels deep, lists 10^12 files.
func TestOfCommitStopsListingATreeBeyondTheBound(t *testing.T) {
	repository := newRepository(t)
	repository.write("file", "content")
	repository.commitAll("first")
	tree := repository.wideTree("100644 blob " + repository.git("rev-parse", "HEAD:file"))

	taken, err := snapshot.OfCommit(t.Context(), repository.root, repository.git("commit-tree", "-m", "wide", tree))

	require.NoError(t, err, "the server judges it")
	require.Equal(t, tree, taken.Tree)
}

// Empty directories count too: the listing of this tree names no file at all.
func TestOfCommitStopsListingATreeOfEmptyDirectories(t *testing.T) {
	repository := newRepository(t)
	tree := repository.wideTree("040000 tree " + repository.mktree(""))

	taken, err := snapshot.OfCommit(t.Context(), repository.root, repository.git("commit-tree", "-m", "empty", tree))

	require.NoError(t, err, "the server judges it")
	require.Equal(t, tree, taken.Tree)
}

// A treeless clone lacks the tree of an earlier commit: it is named, not fetched.
func TestOfCommitNamesAMissingTreeWithoutFetchingIt(t *testing.T) {
	origin := newRepository(t)
	origin.git("config", "uploadpack.allowFilter", "true")
	origin.write("directory/file", "first")
	origin.commitAll("first")
	first := origin.git("rev-parse", "HEAD")
	origin.write("directory/file", "second")
	origin.commitAll("second")
	clone := filepath.Join(t.TempDir(), "clone")
	origin.git("clone", "-q", "--filter=tree:0", "file://"+origin.root, clone)

	for range 2 { // the second answer shows that the first fetched nothing
		_, err := snapshot.OfCommit(t.Context(), clone, first)
		require.ErrorIs(t, err, snapshot.ErrIncomplete)
	}
}

// wideTree is a tree of ten times the entry, twelve levels deep: 10^12 of it, listed.
func (r gitRepository) wideTree(entry string) string {
	r.t.Helper()
	var tree string
	for range 12 {
		var listing strings.Builder
		for index := range 10 {
			fmt.Fprintf(&listing, "%s\t%d\n", entry, index)
		}
		tree = r.mktree(listing.String())
		entry = "040000 tree " + tree
	}
	return tree
}

func (r gitRepository) mktree(listing string) string {
	r.t.Helper()
	command := exec.CommandContext(r.t.Context(), "git", "-C", r.root, "mktree")
	command.Stdin = strings.NewReader(listing)
	output, err := command.Output()
	require.NoError(r.t, err)
	return strings.TrimSpace(string(output))
}
