package git_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

// A project's tree reads as the units' plan reads it (B120, B121): every entry with its mode and
// id, directories included, a path with a newline and a symbolic link among them, and its blobs
// in one batch, from the bare repository.
func TestATreeReadsItsEntriesAndBlobs(t *testing.T) {
	t.Parallel()
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	caller.write("go.mod", "module example.com/m\n")
	caller.write("a/a.go", "package a\n")
	caller.write("a/odd\nname.txt", "odd\n")
	require.NoError(t, os.WriteFile(filepath.Join(caller.directory, "run.sh"), []byte("#!/bin/sh\n"), 0o755)) //nolint:gosec // G306: an executable of the fixture
	require.NoError(t, os.Symlink("a/a.go", filepath.Join(caller.directory, "link")))
	tree := caller.tree()
	commit := caller.commit(tree)
	caller.git("push", "--quiet", repositories.Path(project), commit+":refs/bases/units")

	read := repositories.Tree(project, tree)
	entries, err := read.Entries(t.Context())
	require.NoError(t, err)
	byPath := map[string]units.Entry{}
	for _, entry := range entries {
		byPath[entry.Path] = entry
	}
	require.Equal(t, units.ModeDirectory, byPath["a"].Mode)
	require.Equal(t, units.ModeFile, byPath["a/a.go"].Mode)
	require.Equal(t, units.ModeFile, byPath["a/odd\nname.txt"].Mode, "a newline in a path survives the listing")
	require.Equal(t, units.ModeExecutable, byPath["run.sh"].Mode)
	require.Equal(t, units.ModeSymlink, byPath["link"].Mode)

	blobs, err := read.Blobs(t.Context(), []string{byPath["a/a.go"].ID, byPath["link"].ID, byPath["go.mod"].ID})
	require.NoError(t, err)
	require.Equal(t, "package a\n", string(blobs[byPath["a/a.go"].ID]))
	require.Equal(t, "a/a.go", string(blobs[byPath["link"].ID]), "a link's blob is its text")
	require.Equal(t, "module example.com/m\n", string(blobs[byPath["go.mod"].ID]))

	layout, err := units.Read(t.Context(), read)
	require.NoError(t, err)
	require.Equal(t, "example.com/m", layout.ModulePath())
}
