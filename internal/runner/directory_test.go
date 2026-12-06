package runner

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A job's directory is a clean relative path to a directory of the tree, every component a real
// directory; anything else is refused before execve (B130).
func TestAJobsDirectoryIsADirectoryOfTheTree(t *testing.T) {
	t.Parallel()
	workspace := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "internal", "service"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "internal", "file.go"), nil, 0o600))
	require.NoError(t, os.Symlink(filepath.Join(workspace, "internal"), filepath.Join(workspace, "linked")))
	require.NoError(t, os.Symlink(os.TempDir(), filepath.Join(workspace, "outside")))

	directory, err := jobDirectory(workspace, "")
	require.NoError(t, err)
	require.Equal(t, workspace, directory, "empty: the workspace itself")
	directory, err = jobDirectory(workspace, "internal/service")
	require.NoError(t, err)
	require.Equal(t, filepath.Join(workspace, "internal", "service"), directory)

	for _, refused := range []string{
		"..", "../x", "/internal", "internal/../internal", "internal/", "./internal", ".", "internal//service",
		"internal/file.go", "missing", "linked", "linked/service", "outside",
	} {
		_, err := jobDirectory(workspace, refused)
		require.ErrorIs(t, err, errDirectory, "%q is refused", refused)
	}
}
