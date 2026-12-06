package git_test

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
)

// commitIn makes a commit of a tree holding name in the project's repository, with the parents and
// a committer time, and answers its id and its tree.
func commitIn(t *testing.T, directory, name string, committed int, parents ...string) (string, string) {
	t.Helper()
	blob := runGitInput(t, directory, name, "hash-object", "-w", "--stdin")
	tree := runGitInput(t, directory, "100644 blob "+blob+"\t"+name+"\n", "mktree")
	arguments := []string{"-c", "user.name=a", "-c", "user.email=a@example.com", "commit-tree", tree, "-m", name}
	for _, parent := range parents {
		arguments = append(arguments, "-p", parent)
	}
	stamp := fmt.Sprintf("%d +0000", committed)
	commit := runGitWithEnvironment(t, directory, []string{"GIT_COMMITTER_DATE=" + stamp, "GIT_AUTHOR_DATE=" + stamp}, arguments...)
	return commit, tree
}

func TestAWalkFollowsTheFirstParentChainNewestFirstToItsLimit(t *testing.T) {
	t.Parallel()
	repositories, project := newRepositories(t), uuid.New()
	require.NoError(t, repositories.Ensure(t.Context(), project))
	directory := repositories.Path(project)
	first, firstTree := commitIn(t, directory, "first", 1700001000)
	side, _ := commitIn(t, directory, "side", 1700001500, first)
	second, secondTree := commitIn(t, directory, "second", 1700002000, first)
	merge, mergeTree := commitIn(t, directory, "merge", 1700003000, second, side)

	var marks []git.TrustMark
	more, err := repositories.FirstParentMarks(t.Context(), project, git.FirstParentWalk{Head: merge, Limit: 10}, func(mark git.TrustMark) error {
		marks = append(marks, mark)
		return nil
	})

	require.NoError(t, err)
	require.False(t, more)
	require.Equal(t, []git.TrustMark{
		{Commit: merge, Tree: mergeTree, Committed: 1700003000, Parent: second},
		{Commit: second, Tree: secondTree, Committed: 1700002000, Parent: first},
		{Commit: first, Tree: firstTree, Committed: 1700001000},
	}, marks, "the merge's side commit is not on the chain; each mark names its first parent")

	marks = nil
	more, err = repositories.FirstParentMarks(t.Context(), project, git.FirstParentWalk{Head: merge, Limit: 2}, func(mark git.TrustMark) error {
		marks = append(marks, mark)
		return nil
	})
	require.NoError(t, err)
	require.True(t, more, "a commit beyond the limit")
	require.Len(t, marks, 2)

	marks = nil
	more, err = repositories.FirstParentMarks(t.Context(), project, git.FirstParentWalk{Head: merge, Stop: first, Limit: 10}, func(mark git.TrustMark) error {
		marks = append(marks, mark)
		return nil
	})
	require.NoError(t, err)
	require.False(t, more)
	require.Len(t, marks, 2, "a fast-forward's additions stop at the stop: head ^stop")
	require.Equal(t, []string{merge, second}, []string{marks[0].Commit, marks[1].Commit})
	require.Equal(t, first, marks[1].Parent, "the oldest addition joins the stop")
}

func runGitWithEnvironment(t *testing.T, directory string, environment []string, arguments ...string) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", append([]string{"-C", directory}, arguments...)...)
	command.Env = append(append(os.Environ(), "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull), environment...)
	output, err := command.CombinedOutput()
	require.NoError(t, err, string(output))
	return strings.TrimSpace(string(output))
}
