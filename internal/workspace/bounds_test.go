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

	"github.com/govengers/builder/internal/model"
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
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Bounds: model.TreeBounds{MaximumFiles: 100, MaximumBytes: 1 << 30}})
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

// A preparation holds the bounds exactly: as many files and bytes as they allow are written, one
// file or one byte more is the tree's fault, named by the bound it passed (B71, B92).
func TestAPreparationHoldsTheFilesAndBytesBoundsExactly(t *testing.T) {
	t.Parallel()
	bounds := model.TreeBounds{MaximumFiles: 10, MaximumBytes: 100}
	// ten files in ten directories: twice the files in entries, all the entries the bounds allow
	spread := map[string]string{}
	for index := range 10 {
		spread[fmt.Sprintf("d%d/f.txt", index)] = "x"
	}
	files := func(count, size int) map[string]string {
		listed := map[string]string{}
		for index := range count {
			listed[fmt.Sprintf("dir/f%d.txt", index)] = strings.Repeat("x", size)
		}
		return listed
	}
	for name, test := range map[string]struct {
		files   map[string]string
		refusal string
	}{
		"at the bounds":      {files: files(10, 10)},
		"at the entry bound": {files: spread},
		"one file more":      {files: files(11, 1), refusal: "more than 10 files"},
		"one byte more":      {files: map[string]string{"a.txt": strings.Repeat("x", 101)}, refusal: "more than 100 bytes"},
		// a file behind the link: the link's bytes count towards what comes after it
		"bytes in a link": {files: map[string]string{"a.txt": strings.Repeat("x", 98), "link": "->" + strings.Repeat("l", 2), "z.txt": "x"}, refusal: "more than 100 bytes"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			source := newSource(t, "sha1")
			commit := source.commit(test.files, "")
			workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Bounds: bounds})
			require.NoError(t, err)

			err = workspaces.Prepare(t.Context(), workspace.Preparation{
				Source: source.gitDirectory(), Directory: filepath.Join(t.TempDir(), "workspace"), Tree: source.treeOf(commit), Commit: commit,
			})

			if test.refusal == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, workspace.ErrTree)
			require.ErrorContains(t, err, test.refusal)
		})
	}
}

// legacyTree writes a tree of one file, a.txt, with the legacy mode 100664.
func (s *source) legacyTree(content string) string {
	s.t.Helper()
	raw, err := hex.DecodeString(s.gitInput(content, "hash-object", "-w", "--stdin"))
	require.NoError(s.t, err)
	return s.gitInput("100664 a.txt\x00"+string(raw), "hash-object", "-t", "tree", "--literally", "-w", "--stdin")
}

// A tree whose objects carry the legacy mode 100664 (fsck only warns about it) is written as git
// reads it, 100644, and proven equal: git reads both trees' modes the same way.
func TestATreeWithTheLegacyFileModeIsPreparedAndProvenEqual(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	tree := source.legacyTree("hello\n")
	require.Contains(t, source.git("cat-file", "tree", tree), "100664 a.txt", "the object holds the legacy mode")
	commit := source.git("commit-tree", tree, "-m", "legacy mode")
	directory := filepath.Join(t.TempDir(), "workspace")

	require.NoError(t, newWorkspaces(t).Prepare(t.Context(), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: tree, Commit: commit}))

	content, err := os.ReadFile(filepath.Join(directory, "a.txt")) //nolint:gosec // G304: the test's own workspace
	require.NoError(t, err)
	require.Equal(t, "hello\n", string(content))
	require.Equal(t, commit, gitIn(t, directory, "rev-parse", "HEAD"))
}
