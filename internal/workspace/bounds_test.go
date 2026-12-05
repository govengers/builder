package workspace_test

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1" //nolint:gosec // G505: git's object ids, not a security hash
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/workspace"
)

// A chain of 1 500 nested names of 255 bytes is a few hundred kilobytes of objects whose listing
// would be about 288 MB: the listing is streamed and refused at the first path over 4096 bytes,
// in memory that does not grow with the chain (review of W9a A1).
func TestADeepChainIsTheTreesFaultInBoundedMemory(t *testing.T) { //nolint:paralleltest // the process's allocations measure this test alone only while no other test runs
	source := newSource(t, "sha1")
	blob := source.gitInput("x\n", "hash-object", "-w", "--stdin")
	tree, mode := blob, "100644"
	for range 1500 {
		tree = writeLooseTree(t, source, mode+" "+strings.Repeat("d", 255), tree)
		mode = "40000"
	}
	commit := source.git("commit-tree", tree, "-m", "deep")
	var err error

	allocated := allocatedDuring(func() {
		err = newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: tree, Commit: commit})
	})

	require.ErrorIs(t, err, workspace.ErrTree)
	require.ErrorContains(t, err, "a path of more than 4096 bytes")
	require.Less(t, allocated, uint64(32<<20), "the listing is not held")
}

// A link's blob is read no further than a link's bound: a "link" of 16 MiB is refused from its
// size alone.
func TestAHugeLinkIsRefusedFromItsSize(t *testing.T) { //nolint:paralleltest // the process's allocations measure this test alone only while no other test runs
	source := newSource(t, "sha1")
	huge := source.gitInput(strings.Repeat("l", 16<<20), "hash-object", "-w", "--stdin")
	tree := source.gitInput("120000 blob "+huge+"\tlink\n", "mktree")
	commit := source.git("commit-tree", tree, "-m", "huge link")
	var err error

	allocated := allocatedDuring(func() {
		err = newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: tree, Commit: commit})
	})

	require.ErrorIs(t, err, workspace.ErrTree)
	require.Less(t, allocated, uint64(4<<20), "the target was not read")
}

func TestANameProbeFindsAFileSystemThatComparesBytes(t *testing.T) {
	t.Parallel()
	err := workspace.RequireExactNames(t.TempDir())
	if runtime.GOOS == "linux" {
		require.NoError(t, err, "Linux compares names byte for byte")
		return
	}
	if err != nil {
		require.ErrorContains(t, err, "for one name")
	}
}

func TestAPanicOfAGoroutineIsAnErrorNotACrash(t *testing.T) {
	t.Parallel()
	var told error

	err := <-workspace.GoRun(func() error { panic("broken") }, func(err error) { told = err })

	require.ErrorContains(t, err, "panic: broken")
	require.Equal(t, err, told, "the pipe's reader is told before the caller")
	require.NoError(t, <-workspace.GoRun(func() error { return nil }, func(error) { t.Error("no panic, nothing told") }))
	require.True(t, errors.Is(<-workspace.GoRun(func() error { return os.ErrClosed }, nil), os.ErrClosed))
}

// writeLooseTree writes a tree object of one entry ("<mode> <name>", the child's id) as a loose
// object, without a git process: a chain of a thousand levels in milliseconds.
func writeLooseTree(t *testing.T, source *source, entry, child string) string {
	t.Helper()
	binary, err := hex.DecodeString(child)
	require.NoError(t, err)
	content := append([]byte(entry+"\x00"), binary...)
	object := append([]byte(fmt.Sprintf("tree %d\x00", len(content))), content...)
	sum := sha1.Sum(object) //nolint:gosec // G401: git's object id
	id := hex.EncodeToString(sum[:])
	var compressed bytes.Buffer
	writer := zlib.NewWriter(&compressed)
	_, err = writer.Write(object)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	directory := filepath.Join(source.gitDirectory(), "objects", id[:2])
	require.NoError(t, os.MkdirAll(directory, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, id[2:]), compressed.Bytes(), 0o600))
	return id
}

// allocatedDuring answers the bytes the process allocated while work ran.
func allocatedDuring(work func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	work()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// The writer's own guard behind intake's: a tree whose directories name one subtree twice at every
// level is refused at MaximumEntries, its directories written only up to the bound.
func TestTheWriterRefusesMoreEntriesThanItsBound(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	tree := source.gitInput("", "mktree")
	for range 10 {
		tree = source.gitInput("040000 tree "+tree+"\ta\n040000 tree "+tree+"\tb\n", "mktree")
	}
	commit := source.git("commit-tree", tree, "-m", "2 046 directories in 11 tree objects")
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), MaximumEntries: 200})
	require.NoError(t, err)
	directory := filepath.Join(t.TempDir(), "workspace")

	err = workspaces.Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: tree, Commit: commit})

	require.ErrorIs(t, err, workspace.ErrTree)
	require.ErrorContains(t, err, "more than 200 files and directories")
	written := 0
	require.NoError(t, filepath.WalkDir(directory, func(path string, entry os.DirEntry, err error) error {
		if entry.IsDir() && entry.Name() == ".git" {
			return filepath.SkipDir
		}
		written++
		return err
	}))
	require.LessOrEqual(t, written, 201, "the workspace and at most 200 entries")
}
