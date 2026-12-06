package runner

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// A job's directory is a clean relative path to a directory of the tree, every component a real
// directory, no symbolic link even one that stays inside the tree; anything else is refused before
// execve, its reason quoting the path (B130).
func TestAJobsDirectoryIsADirectoryOfTheTree(t *testing.T) {
	t.Parallel()
	workspace := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(workspace, "internal", "service"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(workspace, "internal", "file.go"), nil, 0o600))
	require.NoError(t, os.Symlink("internal", filepath.Join(workspace, "inside")))          // relative, the last component
	require.NoError(t, os.Symlink("..", filepath.Join(workspace, "internal", "up")))        // relative, a middle component
	require.NoError(t, os.Symlink(os.TempDir(), filepath.Join(workspace, "outside")))       // absolute, out of the tree
	require.NoError(t, os.Symlink("service", filepath.Join(workspace, "internal", "near"))) // relative, beside its target

	require.NoError(t, checkJobDirectory(workspace, ""), "empty: the workspace itself")
	require.NoError(t, checkJobDirectory(workspace, "internal/service"))

	for refused, reason := range map[string]string{
		"..": "not a clean relative path", "../x": "not a clean relative path", "/internal": "not a clean relative path",
		"internal/../internal": "not a clean relative path", "internal/": "not a clean relative path",
		"./internal": "not a clean relative path", ".": "not a clean relative path", "internal//service": "not a clean relative path",
		"internal/file.go": `"internal/file.go" is not a directory`, "missing": `"missing" does not exist`,
		"inside": `"inside" is a symbolic link`, "internal/up/internal": `"internal/up" is a symbolic link`,
		"outside": `"outside" is a symbolic link`, "internal/near": `"internal/near" is a symbolic link`,
		"bad\x1b[2Jname": `"bad\x1b[2Jname" does not exist`,
	} {
		err := checkJobDirectory(workspace, refused)
		require.ErrorIs(t, err, errDirectory, "%q is refused", refused)
		require.Contains(t, err.Error(), reason, "%q", refused)
	}
}
