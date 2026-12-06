//go:build linux

package runner

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/govengers/builder/internal/runner/protocol"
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
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "other", "b"), 0o750))
	require.NoError(t, os.Rename(filepath.Join(workspace, "a"), filepath.Join(workspace, "a.real")))
	require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "a.link")))
	require.NoError(t, os.Symlink("other", filepath.Join(workspace, "a.inside"))) // a link inside the tree: RESOLVE_NO_SYMLINKS refuses it too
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
			_ = os.Rename(filepath.Join(workspace, "a.inside"), filepath.Join(workspace, "a"))
			_ = os.Rename(filepath.Join(workspace, "a"), filepath.Join(workspace, "a.inside"))
		}
	}()
	opened, escaped, linked := 0, 0, 0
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
		if strings.HasPrefix(target, filepath.Join(workspace, "other")) {
			linked++ // reached through the link inside the tree
		}
		require.NoError(t, directory.Close())
	}
	close(done)
	<-swapped
	require.Zero(t, escaped, "of %d opened, none outside the workspace", opened)
	require.Zero(t, linked, "of %d opened, none through a link inside the tree", opened)
}

// The command starts in the directory the runner opened, by its descriptor: the directory renamed
// aside and a link out of the workspace put at its path after the open, the command still runs in
// the renamed directory, inside the workspace (B130).
func TestTheCommandStartsThroughTheDescriptor(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat("/proc/self/fd"); err != nil {
		t.Skip("no /proc: the descriptor has no path")
	}
	workspace, outside := t.TempDir(), t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "d"), 0o750))
	loop := &eventLoop{runner: &Runner{options: Options{Directory: workspace, Environment: []string{"PATH=/usr/bin:/bin"}}}}
	loop.opened = func() { // the swap lands between the loop's open and its start
		require.NoError(t, os.Rename(filepath.Join(workspace, "d"), filepath.Join(workspace, "d.aside")))
		require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "d")))
	}
	command, err := loop.start(protocol.Job{Command: []string{"pwd", "-P"}, Directory: "d"})
	require.NoError(t, err)
	output, err := io.ReadAll(command.output)
	require.NoError(t, err)
	_ = command.output.Close()
	var status syscall.WaitStatus
	_, err = syscall.Wait4(command.pid, &status, 0, nil)
	require.NoError(t, err)
	resolved, err := filepath.EvalSymlinks(filepath.Join(workspace, "d.aside"))
	require.NoError(t, err)
	require.Equal(t, resolved+"\n", string(output), "the renamed directory, not the link's target")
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

// A failed openat2 is split by its cause: a component swapped since the check refuses the job's
// directory, a kernel or a profile without openat2 is the runner's own failure (B130).
func TestAFailedOpenIsSplitByItsCause(t *testing.T) {
	t.Parallel()
	for _, swapped := range []error{unix.ELOOP, unix.ENOENT, unix.ENOTDIR, unix.EXDEV} {
		err := openError("d", swapped)
		require.ErrorIs(t, err, errDirectory, swapped.Error())
		require.Contains(t, err.Error(), `"d" changed since its check`)
	}
	err := openError("d", unix.EACCES)
	require.ErrorIs(t, err, errDirectory, "a mode changed since the check")
	require.Contains(t, err.Error(), `"d" cannot be read`)
	err = openError("d", unix.ENOSYS)
	require.NotErrorIs(t, err, errDirectory)
	require.Contains(t, err.Error(), "the kernel has no openat2")
	err = openError("d", unix.EPERM)
	require.NotErrorIs(t, err, errDirectory)
	require.ErrorIs(t, err, unix.EPERM, "a seccomp profile's refusal, named")
}
