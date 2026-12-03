package snapshot_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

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
