package execute

import (
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// foreign is a root in which another user owns every directory of one of the names: its mode cannot
// be set, and nothing in it removed or moved. A test cannot make such files itself.
type foreign struct {
	*os.Root
	names []string
}

func (f foreign) owns(name string) bool { return slices.Contains(f.names, path.Base(name)) }

func (f foreign) Chmod(name string, mode os.FileMode) error {
	if f.owns(name) {
		return fs.ErrPermission
	}
	return f.Root.Chmod(name, mode)
}

func (f foreign) Remove(name string) error {
	if f.owns(path.Dir(name)) {
		return fs.ErrPermission
	}
	return f.Root.Remove(name)
}

func (f foreign) Rename(from, target string) error {
	if f.owns(path.Dir(from)) {
		return fs.ErrPermission
	}
	return f.Root.Rename(from, target)
}

// What another user owns and holds something stays with the directories around it, at any depth,
// and everything else goes; an empty directory of that user goes too.
func TestARemovalLeavesOnlyWhatAnotherUserHolds(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	for _, name := range []string{"workspace/app/src", "workspace/deep/er/linked/go-build", "workspace/pkg/inner", "workspace/theirs", "outputs"} {
		require.NoError(t, os.MkdirAll(filepath.Join(directory, name), 0o750))
	}
	for _, name := range []string{"workspace/pkg/inner/x.go", "workspace/tree.txt", "outputs/seen"} {
		require.NoError(t, os.WriteFile(filepath.Join(directory, name), []byte("x"), 0o600))
	}
	root, err := os.OpenRoot(directory)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })

	require.ErrorIs(t, flatten(foreign{Root: root, names: []string{"app", "linked", "theirs"}}), fs.ErrPermission)

	var left []string
	require.NoError(t, fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.IsDir() {
			left = append(left, name) // a file would be named too
			return err
		}
		if entries, readErr := fs.ReadDir(root.FS(), name); readErr != nil || len(entries) == 0 {
			left = append(left, name)
			return readErr
		}
		return nil
	}))
	require.Len(t, left, 2, "%v", left)
	require.Contains(t, left, "workspace/app/src")
	require.True(t, slices.ContainsFunc(left, func(name string) bool { return strings.HasSuffix(name, "linked/go-build") }), "%v", left)
}
