package execute_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
)

func names(outputs []execute.Output) []string {
	copied := []string{}
	for _, output := range outputs {
		copied = append(copied, output.Name())
	}
	return copied
}

// writeAt is writeBelow with the directories on the way.
func writeAt(t *testing.T, root, name, content string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Dir(filepath.Join(root, name)), 0o750))
	writeBelow(t, root, name, content)
}

// The declared files are copied, once each, and nothing else of the workspace counts or comes
// along; a pattern without a file is named.
func TestOnlyTheDeclaredFilesOfTheWorkspaceAreCopied(t *testing.T) {
	t.Parallel()
	workspace, into := t.TempDir(), filepath.Join(t.TempDir(), "copied")
	writeAt(t, workspace, "cover.out", "profile")
	writeAt(t, workspace, "report/a.xml", "a")
	writeAt(t, workspace, "report/b.xml", "b")
	writeAt(t, workspace, "report/notes.txt", "no")
	writeAt(t, workspace, "report/deeper/c.xml", "no")
	for _, name := range []string{"one", "two", "three", "four", "five", "six"} {
		writeAt(t, workspace, "source/"+name, "checked out")
	}

	copied, unwritten, err := execute.CopyDeclared(t.Context(), workspace, into,
		[]string{"cover.out", "report/*.xml", "report/a.*", "absent", "gone/*.xml"},
		execute.OutputBounds{Bytes: 1 << 20, Entries: 8})

	require.NoError(t, err)
	assert.Equal(t, []string{"cover.out", "report/a.xml", "report/b.xml"}, names(copied))
	assert.Equal(t, []string{"absent", "gone/*.xml"}, unwritten)
	content, err := fs.ReadFile(os.DirFS(into), "report/b.xml")
	require.NoError(t, err)
	assert.Equal(t, "b", string(content))
	assert.NoFileExists(t, filepath.Join(into, "report", "notes.txt"))
}

// A link is never followed, neither as the file nor on the way to it, and a pipe is not opened:
// each leaves its pattern unwritten.
func TestADeclaredOutputIsNeverALinkOrAPipe(t *testing.T) {
	t.Parallel()
	workspace, outside := t.TempDir(), t.TempDir()
	writeAt(t, outside, "secret", "the host's")
	writeAt(t, workspace, "real/file", "inside")
	require.NoError(t, os.Symlink(filepath.Join(outside, "secret"), filepath.Join(workspace, "out")))
	require.NoError(t, os.Symlink("real/file", filepath.Join(workspace, "inside")))
	require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "away")))
	require.NoError(t, os.Symlink("real", filepath.Join(workspace, "alias")))
	require.NoError(t, syscall.Mkfifo(filepath.Join(workspace, "pipe"), 0o600))
	patterns := []string{"out", "inside", "away/secret", "alias/file", "alias/*", "pipe", "real"}

	copied, unwritten, err := execute.CopyDeclared(t.Context(), workspace, filepath.Join(t.TempDir(), "copied"), patterns, bounds(1<<20))

	require.NoError(t, err)
	assert.Empty(t, copied)
	assert.Equal(t, patterns, unwritten)
}

// The bound of bytes is over all patterns together, the bound of entries over what they list.
func TestDeclaredOutputsOverABoundStopTheCopy(t *testing.T) {
	t.Parallel()
	workspace := t.TempDir()
	writeAt(t, workspace, "a", "123456")
	writeAt(t, workspace, "b", "123456")

	_, _, err := execute.CopyDeclared(t.Context(), workspace, filepath.Join(t.TempDir(), "copied"), []string{"a", "b"}, bounds(10))
	require.ErrorIs(t, err, execute.ErrOutputsTooLarge)
	_, _, err = execute.CopyDeclared(t.Context(), workspace, filepath.Join(t.TempDir(), "copied"), []string{"*"}, execute.OutputBounds{Bytes: 100, Entries: 1})
	require.ErrorIs(t, err, execute.ErrOutputsTooMany)
}

// A trailing "/..." takes every regular file below a match, links skipped, under the same bounds
// (B140).
func TestASubtreeOfTheWorkspaceIsCopied(t *testing.T) {
	t.Parallel()
	workspace, outside := t.TempDir(), t.TempDir()
	writeAt(t, outside, "secret", "the host's")
	writeAt(t, workspace, "coverage/a.out", "a")
	writeAt(t, workspace, "coverage/deeper/.b", "b")
	writeAt(t, workspace, "single", "file")
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "empty", "inner"), 0o750))
	require.NoError(t, os.Symlink(outside, filepath.Join(workspace, "coverage", "away")))

	copied, unwritten, err := execute.CopyDeclared(t.Context(), workspace, filepath.Join(t.TempDir(), "copied"),
		[]string{"coverage/...", "single/...", "empty/..."}, bounds(1<<20))

	require.NoError(t, err)
	assert.Equal(t, []string{"coverage/a.out", "coverage/deeper/.b", "single"}, names(copied))
	assert.Equal(t, []string{"empty/..."}, unwritten)
	_, _, err = execute.CopyDeclared(t.Context(), workspace, filepath.Join(t.TempDir(), "copied"), []string{"coverage/..."},
		execute.OutputBounds{Bytes: 1 << 20, Entries: 2})
	require.ErrorIs(t, err, execute.ErrOutputsTooMany)
}
