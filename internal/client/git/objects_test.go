package git_test

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/git"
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
	require.Equal(t, tree, read.Root())
	byPath := map[string]units.Entry{}
	require.NoError(t, read.Entries(t.Context(), func(entry units.Entry) error {
		byPath[entry.Path] = entry
		return nil
	}))
	require.Equal(t, units.ModeDirectory, byPath["a"].Mode)
	require.Equal(t, units.ModeFile, byPath["a/a.go"].Mode)
	require.Equal(t, units.ModeFile, byPath["a/odd\nname.txt"].Mode, "a newline in a path survives the listing")
	require.Equal(t, units.ModeExecutable, byPath["run.sh"].Mode)
	require.Equal(t, units.ModeSymlink, byPath["link"].Mode)

	blobs := map[string]string{}
	complete := map[string]bool{}
	require.NoError(t, read.Blobs(t.Context(), []string{byPath["a/a.go"].ID, byPath["link"].ID, byPath["go.mod"].ID}, 9, func(id string, head []byte, whole bool) error {
		blobs[id], complete[id] = string(head), whole
		return nil
	}))
	require.Equal(t, "package a", blobs[byPath["a/a.go"].ID], "a head of at most 9 bytes")
	require.False(t, complete[byPath["a/a.go"].ID])
	require.Equal(t, "a/a.go", blobs[byPath["link"].ID], "a link's blob is its text")
	require.True(t, complete[byPath["link"].ID])
	require.Equal(t, "module ex", blobs[byPath["go.mod"].ID])

	layout, err := units.Read(t.Context(), read)
	require.NoError(t, err)
	require.Equal(t, "example.com/m", layout.ModulePath())
}

// A listing longer than any captured output (4 MiB) streams whole: every entry, none cut, and a
// blob far over its head's bound costs the head alone. Not parallel: its 40 000 entries and 8 MiB
// blob would load the package's timed tests (the collection's windows) that run beside it.
func TestALongListingStreamsWhole(t *testing.T) { //nolint:paralleltest // see above
	repositories := newRepositories(t)
	project := uuid.Must(uuid.NewV7())
	require.NoError(t, repositories.Ensure(t.Context(), project))
	caller := newCheckout(t)
	big := strings.Repeat("x", 8<<20)
	content, err := caller.runInput(big, "hash-object", "-w", "--stdin")
	require.NoError(t, err)
	bigBlob := strings.TrimSpace(content)
	var listing strings.Builder
	const files = 40000
	for index := range files {
		fmt.Fprintf(&listing, "100644 blob %s\ta-rather-long-file-name-as-fixtures-have-them-%06d.txt\n", bigBlob, index)
	}
	tree, err := caller.runInput(listing.String(), "mktree")
	require.NoError(t, err)
	tree = strings.TrimSpace(tree)
	caller.git("push", "--quiet", repositories.Path(project), caller.commit(tree)+":refs/bases/long")

	read := repositories.Tree(project, tree)
	count := 0
	require.NoError(t, read.Entries(t.Context(), func(units.Entry) error { count++; return nil }))
	require.Equal(t, files, count, "every entry of a listing over 4 MiB")

	var heads int
	require.NoError(t, read.Blobs(t.Context(), []string{bigBlob, bigBlob}, 64<<10, func(_ string, head []byte, whole bool) error {
		require.Len(t, head, 64<<10)
		require.False(t, whole)
		heads++
		return nil
	}))
	require.Equal(t, 2, heads, "an 8 MiB blob read past twice in one reader")
}

// A listing whose last record has no end is an error, never a last entry cut short.
func TestACutListingIsAnError(t *testing.T) {
	t.Parallel()
	id := strings.Repeat("a", 40)
	whole := "100644 blob " + id + "\tfirst.txt\x00"
	var entries []units.Entry
	visit := func(entry units.Entry) error { entries = append(entries, entry); return nil }
	require.NoError(t, git.ReadListing(bufio.NewReader(strings.NewReader(whole)), visit))
	require.Len(t, entries, 1)
	err := git.ReadListing(bufio.NewReader(strings.NewReader(whole+"100644 blob "+id+"\tcut-in-its-na")), visit)
	require.Error(t, err, "a record without its NUL")
	err = git.ReadListing(bufio.NewReader(strings.NewReader(whole+"100644 blob "+id[:20])), visit)
	require.Error(t, err, "a record cut in its header")
}
