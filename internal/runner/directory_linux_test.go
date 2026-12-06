//go:build linux

package runner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A component swapped for a link out of the workspace after the check, by a writer of the
// sandbox's uid, never moves the job out of /workspace: the directory is opened beneath it without
// following any link, and the command starts in it by its descriptor (B130). Executed: before this
// rule, about 1 job in 400 ran outside.
func TestASwappedComponentNeverMovesTheJobOut(t *testing.T) {
	t.Parallel()
	workspace, outside := t.TempDir(), t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(outside, "b"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "a", "b"), 0o750))
	require.NoError(t, os.Rename(filepath.Join(workspace, "a"), filepath.Join(workspace, "a.real")))
	require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "a.link")))
	done := make(chan struct{})
	swapped := make(chan struct{})
	go func() { // swaps "a" between the real directory and the link out, as fast as it can
		defer close(swapped)
		for {
			select {
			case <-done:
				return
			default:
			}
			_ = os.Rename(filepath.Join(workspace, "a.real"), filepath.Join(workspace, "a"))
			_ = os.Rename(filepath.Join(workspace, "a"), filepath.Join(workspace, "a.real"))
			_ = os.Rename(filepath.Join(workspace, "a.link"), filepath.Join(workspace, "a"))
			_ = os.Rename(filepath.Join(workspace, "a"), filepath.Join(workspace, "a.link"))
		}
	}()
	opened, escaped := 0, 0
	for range 2000 {
		directory, err := openJobDirectory(workspace, "a/b")
		if err != nil {
			continue // refused: the swap was seen
		}
		opened++
		target, err := os.Readlink(dirPath(directory))
		require.NoError(t, err)
		if !strings.HasPrefix(target, workspace+"/") {
			escaped++
		}
		require.NoError(t, directory.Close())
	}
	close(done)
	<-swapped
	require.Zero(t, escaped, "of %d opened, none outside the workspace", opened)
}

// A directory the job's user cannot enter is refused with a reason that names it, not the command.
func TestADirectoryThatCannotBeEnteredIsNamed(t *testing.T) {
	t.Parallel()
	if os.Getuid() == 0 {
		t.Skip("root enters any directory")
	}
	workspace := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "closed"), 0o750))
	require.NoError(t, os.Chmod(filepath.Join(workspace, "closed"), 0o000))
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(workspace, "closed"), 0o700) }) //nolint:gosec // G302: the test's cleanup
	_, err := openJobDirectory(workspace, "closed")
	require.ErrorIs(t, err, errDirectory)
	require.Contains(t, err.Error(), `"closed" cannot be entered`)
}
