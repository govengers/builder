package snapshot_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/snapshot"
)

// A line is one per worktree and branch, stays from verb to verb and differs for another
// branch, another worktree and another clone.
func TestALineNamesAWorktreeAndABranch(t *testing.T) {
	repository := newRepository(t)
	repository.write("a", "a")
	repository.commitAll("one")
	line := func(directory string) string {
		value, err := snapshot.Line(t.Context(), directory)
		require.NoError(t, err)
		require.Regexp(t, "^[0-9a-f]{64}$", value)
		return value
	}

	main := line(repository.root)

	require.Equal(t, main, line(repository.root))
	repository.git("switch", "-q", "-c", "other")
	require.NotEqual(t, main, line(repository.root))
	repository.git("switch", "-q", "main")
	require.Equal(t, main, line(repository.root))
	linked := filepath.Join(t.TempDir(), "linked")
	repository.git("worktree", "add", "-q", "--force", linked, "main")
	require.NotEqual(t, main, line(linked))
	require.NotEqual(t, main, line(newRepositoryAt(t, t.TempDir()).root))
	require.Empty(t, repository.git("status", "--porcelain"), "the id is no file of the tree")

	// a tag of the branch's name does not move the line
	repository.git("tag", "main")
	require.Equal(t, main, line(repository.root))
	// branches without commits differ, and a detached HEAD is a line of its own
	unborn := newRepositoryAt(t, t.TempDir())
	first := line(unborn.root)
	unborn.git("symbolic-ref", "HEAD", "refs/heads/other")
	require.NotEqual(t, first, line(unborn.root))
	repository.git("switch", "-q", "--detach")
	require.NotEqual(t, main, line(repository.root))

	_, err := snapshot.Line(t.Context(), t.TempDir())
	require.Error(t, err)
}
