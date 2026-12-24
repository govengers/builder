package homecopy_test

import (
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/homecopy"
)

var roomy = homecopy.Bounds{Bytes: 1 << 20, Entries: 1000}

// directories returns an empty home and an empty target.
func directories(t *testing.T) (home, target string) {
	t.Helper()
	return t.TempDir(), t.TempDir()
}

func write(t *testing.T, path, content string, mode fs.FileMode) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	require.NoError(t, os.Chmod(path, mode))
}

func TestFilesDirectoriesAndModesAreCopied(t *testing.T) {
	home, target := directories(t)
	write(t, filepath.Join(home, ".tool/bin/tool"), "#!/bin/sh\n", 0o755)
	write(t, filepath.Join(home, ".tool/read-only"), "kept", 0o400)
	require.NoError(t, os.Mkdir(filepath.Join(home, "empty"), 0o700))
	then := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	require.NoError(t, os.Chtimes(filepath.Join(home, ".tool/bin/tool"), then, then))

	skipped, err := homecopy.Copy(t.Context(), home, target, roomy)

	require.NoError(t, err)
	assert.Empty(t, skipped)
	content, err := os.ReadFile(filepath.Join(target, ".tool/bin/tool")) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	assert.Equal(t, "#!/bin/sh\n", string(content))
	for name, mode := range map[string]fs.FileMode{".tool/bin/tool": 0o755, ".tool/read-only": 0o400} {
		info, err := os.Stat(filepath.Join(target, name))
		require.NoError(t, err)
		assert.Equal(t, mode, info.Mode(), name)
	}
	copied, err := os.Stat(filepath.Join(target, ".tool/bin/tool"))
	require.NoError(t, err)
	assert.True(t, then.Equal(copied.ModTime()))
	assert.DirExists(t, filepath.Join(target, "empty"))
}

func TestALinkStaysALinkAndIsNeverFollowed(t *testing.T) {
	home, target := directories(t)
	outside := t.TempDir()
	write(t, filepath.Join(outside, "secret"), "not the home's", 0o600)
	links := map[string]string{
		"to-directory": outside, "to-file": filepath.Join(outside, "secret"), "up": "../..",
		"dangling": "/tmp/nothing-yet", "device": "/dev/zero",
	}
	for name, pointsAt := range links {
		require.NoError(t, os.Symlink(pointsAt, filepath.Join(home, name)))
	}

	skipped, err := homecopy.Copy(t.Context(), home, target, homecopy.Bounds{Bytes: 0, Entries: len(links)})

	require.NoError(t, err) // no byte of what a link names counts, nor any entry below it
	assert.Empty(t, skipped)
	for name, pointsAt := range links {
		copied, err := os.Readlink(filepath.Join(target, name))
		require.NoError(t, err, name)
		assert.Equal(t, pointsAt, copied, name)
	}
}

func TestAHomeThatIsALinkIsRefused(t *testing.T) {
	outside, target := directories(t)
	write(t, filepath.Join(outside, "file"), "x", 0o600)
	home := filepath.Join(t.TempDir(), "home")
	require.NoError(t, os.Symlink(outside, home))

	_, err := homecopy.Copy(t.Context(), home, target, roomy)

	require.ErrorContains(t, err, "is no directory")
	assert.NoFileExists(t, filepath.Join(target, "file"))
}

// A device node cannot be made without root; a pipe and a socket stand for what is no file.
func TestAPipeAndASocketAreLeftOutWithoutBeingOpened(t *testing.T) {
	home, target := directories(t)
	require.NoError(t, syscall.Mkfifo(filepath.Join(home, "pipe"), 0o600)) // opening it would wait for a writer
	short, err := os.MkdirTemp("", "s")                                    // a socket's path is short
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(short) })
	listening, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(short, "s"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = listening.Close() })
	require.NoError(t, os.Rename(filepath.Join(short, "s"), filepath.Join(home, "socket")))

	skipped, err := homecopy.Copy(t.Context(), home, target, roomy)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"pipe", "socket"}, skipped)
	assert.NoFileExists(t, filepath.Join(target, "pipe"))
	assert.NoFileExists(t, filepath.Join(target, "socket"))
}

func TestNoSetUserGroupOrStickyBitIsKept(t *testing.T) {
	home, target := directories(t)
	write(t, filepath.Join(home, "set"), "x", 0o755|fs.ModeSetuid|fs.ModeSetgid)
	require.NoError(t, os.Mkdir(filepath.Join(home, "shared"), 0o700))
	require.NoError(t, os.Chmod(filepath.Join(home, "shared"), 0o777|fs.ModeSticky|fs.ModeSetgid))
	given, err := os.Stat(filepath.Join(home, "set"))
	require.NoError(t, err)
	require.NotZero(t, given.Mode()&fs.ModeSetuid, "the case needs the bit")

	_, err = homecopy.Copy(t.Context(), home, target, roomy)

	require.NoError(t, err)
	for _, name := range []string{"set", "shared"} {
		info, err := os.Stat(filepath.Join(target, name))
		require.NoError(t, err)
		assert.Zero(t, info.Mode()&(fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky), name)
	}
}

func TestWhatMayNotBeReadIsLeftOut(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads everything")
	}
	home, target := directories(t)
	write(t, filepath.Join(home, "closed-file"), "x", 0)
	write(t, filepath.Join(home, "closed/file"), "x", 0o600)
	write(t, filepath.Join(home, "open"), "x", 0o600)
	require.NoError(t, os.Chmod(filepath.Join(home, "closed"), 0))
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(home, "closed"), 0o700) }) //nolint:gosec // G302: the test's own directory

	skipped, err := homecopy.Copy(t.Context(), home, target, roomy)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"closed", "closed-file"}, skipped)
	assert.FileExists(t, filepath.Join(target, "open"))
}

// An image whose home the sandbox's user may not read, or not reach, runs as it did without a copy.
func TestAHomeClosedToTheUserLeavesTheCopyEmpty(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads everything")
	}
	for name, closed := range map[string]string{"the home": "parent/home", "the directory above it": "parent"} {
		above, target := directories(t)
		home := filepath.Join(above, "parent", "home")
		write(t, filepath.Join(home, "file"), "x", 0o600)
		require.NoError(t, os.Chmod(filepath.Join(above, closed), 0))
		t.Cleanup(func() { _ = os.Chmod(filepath.Join(above, closed), 0o700) }) //nolint:gosec // G302: the test's own directory

		skipped, err := homecopy.Copy(t.Context(), home, target, roomy)

		require.NoError(t, err, name)
		assert.Equal(t, []string{"."}, skipped, name)
		entries, err := os.ReadDir(target)
		require.NoError(t, err)
		assert.Empty(t, entries, name)
	}
}

// A home the user may search and not list copies as empty too.
func TestAHomeThatCannotBeListedLeavesTheCopyEmpty(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads everything")
	}
	home, target := directories(t)
	write(t, filepath.Join(home, "file"), "x", 0o600)
	require.NoError(t, os.Chmod(home, 0o111))       //nolint:gosec // G302: the test's own directory
	t.Cleanup(func() { _ = os.Chmod(home, 0o700) }) //nolint:gosec // G302: the test's own directory

	skipped, err := homecopy.Copy(t.Context(), home, target, roomy)

	require.NoError(t, err)
	assert.Equal(t, []string{"."}, skipped)
}

// Directories nest a hundred deep at most: far above any tool's tree, and a chain of thousands
// would hold the start for minutes.
func TestAHomeNestedTooDeepIsRefused(t *testing.T) {
	chain := func(depth int) string {
		home := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(home, strings.Repeat("d/", depth)), 0o750))
		return home
	}
	target := t.TempDir()

	_, err := homecopy.Copy(t.Context(), chain(100), target, roomy)

	require.NoError(t, err)
	assert.DirExists(t, filepath.Join(target, strings.Repeat("d/", 100)))
	_, err = homecopy.Copy(t.Context(), chain(101), t.TempDir(), roomy)
	require.ErrorIs(t, err, homecopy.ErrTooLarge)
	assert.ErrorContains(t, err, "nested deeper than 100")
}

func TestAHomeAboveABoundIsRefused(t *testing.T) {
	home, _ := directories(t)
	write(t, filepath.Join(home, "a"), "four", 0o600)
	write(t, filepath.Join(home, "b"), "more", 0o600)

	_, err := homecopy.Copy(t.Context(), home, t.TempDir(), homecopy.Bounds{Bytes: 8, Entries: 2})
	require.NoError(t, err, "at both bounds")
	for name, bounds := range map[string]homecopy.Bounds{"bytes": {Bytes: 7, Entries: 2}, "entries": {Bytes: 8, Entries: 1}} {
		_, err := homecopy.Copy(t.Context(), home, t.TempDir(), bounds)
		require.ErrorIs(t, err, homecopy.ErrTooLarge, name)
		assert.ErrorContains(t, err, name)
	}
}

func TestAnImageWithoutAHomeLeavesTheTargetEmpty(t *testing.T) {
	home, target := directories(t)

	_, err := homecopy.Copy(t.Context(), filepath.Join(home, "none"), target, roomy)

	require.NoError(t, err)
	entries, err := os.ReadDir(target)
	require.NoError(t, err)
	assert.Empty(t, entries)
}
