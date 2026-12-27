package workspace_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/workspace"
)

// blobReaders counts the cat-files that stream blobs.
type blobReaders struct {
	countingRunner
	started, streaming atomic.Int64
}

func (b *blobReaders) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, "--batch") {
		b.started.Add(1)
		b.streaming.Add(1)
		defer b.streaming.Add(-1)
	}
	return b.countingRunner.Run(ctx, invocation)
}

// wide is a tree of 300 files in directories, links among them, so that every writer has some.
func wide(t *testing.T) (*source, string) {
	t.Helper()
	made := newSource(t, "sha1")
	files := map[string]string{}
	for index := range 300 {
		files[fmt.Sprintf("d%d/e%d/file-%03d.txt", index%7, index%3, index)] = strings.Repeat("x", index) + "\n"
	}
	return made, made.commit(files, "")
}

// Several writers, each with a cat-file of its own, write one tree whose every file one
// update-index hashes: the preparation's proof holds, and every directory has its time (B92).
func TestSeveralWritersWriteOneTree(t *testing.T) {
	t.Parallel()
	source, commit := wide(t)
	runner := &blobReaders{}
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: runner, Bounds: testBounds()})
	require.NoError(t, err)
	workspace.SetWriters(workspaces, 4)
	directory := filepath.Join(t.TempDir(), "workspace")

	var said map[string]any
	event := wideevent.Begin(wideevent.EmitterFunc(func(emitted *wideevent.Event) { said = emitted.FieldsMap() }), "test")

	require.NoError(t, workspaces.Prepare(wideevent.NewContext(t.Context(), event), workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit}))

	event.Emit()
	checkout, _ := said["checkout"].(map[string]any)
	require.Positive(t, checkout["files_seconds"], "%v", said)

	require.Equal(t, int64(4), runner.started.Load())
	require.Empty(t, gitIn(t, directory, "status", "--porcelain"))
	below, err := os.Stat(filepath.Join(directory, "d1", "e1"))
	require.NoError(t, err)
	expected, err := workspace.TimeOf(source.git("rev-parse", commit+":d1/e1"))
	require.NoError(t, err)
	require.True(t, expected.Equal(below.ModTime()), "a directory's time is set after its files were written")
}

// A writer that fails ends the others, and its failure is the answer and names the file.
func TestAFailingWriterEndsTheOthersAndNamesTheFile(t *testing.T) {
	t.Parallel()
	source, commit := wide(t)
	runner := &countingRunner{}
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: runner, Bounds: testBounds()})
	require.NoError(t, err)
	workspace.SetWriters(workspaces, 4)
	directory := filepath.Join(t.TempDir(), "workspace")
	const taken = "d3/e2/file-101.txt"
	workspace.BeforeWriting(workspaces, func(path string) {
		if path == taken { // a directory where the file goes: its writer cannot create it
			require.NoError(t, os.Mkdir(filepath.Join(directory, taken), 0o750))
		}
	})

	err = ends(t.Context(), t, workspaces, workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit})

	require.ErrorContains(t, err, "create "+taken)
	require.NotErrorIs(t, err, workspace.ErrTree)
	require.Zero(t, runner.running.Load(), "no git process is left running")
	require.Zero(t, runner.openPipes(), "no pipe of a git process is left open")
}

// Never more writers than the processors Go runs on, and four at most.
func TestTheWritersAreBoundedByTheProcessors(t *testing.T) {
	t.Parallel()
	require.Equal(t, min(4, runtime.GOMAXPROCS(0)), workspace.WriterCount())
}

// The tree's fault is the run's, so it is the answer even where another failure came first, and
// every failure stops the gits.
func TestTheTreesFaultWinsOverAnotherFailure(t *testing.T) {
	t.Parallel()
	first, later := errors.New("a writer's failure"), errors.New("another")
	tree := fmt.Errorf("%w: a link's target", workspace.ErrTree)
	stopped := 0

	require.ErrorIs(t, workspace.KeptFailure(func() { stopped++ }, first, tree, later), workspace.ErrTree)
	require.Equal(t, 3, stopped)
	require.Equal(t, first, workspace.KeptFailure(func() {}, first, later), "otherwise the first is kept")
}

// silentBlobs answers no blob to the first cat-file, which only its context ends.
type silentBlobs struct {
	countingRunner
	taken atomic.Bool
}

func (s *silentBlobs) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if slices.Contains(invocation.Arguments, "--batch") && s.taken.CompareAndSwap(false, true) {
		<-ctx.Done()
		return process.Result{}, ctx.Err()
	}
	return s.countingRunner.Run(ctx, invocation)
}

// A writer that waits for a git that says nothing is ended by another writer's failure: the
// preparation ends, and with that failure, never as a workspace written half.
func TestAFailingWriterStopsOneThatStands(t *testing.T) {
	t.Parallel()
	source, commit := wide(t)
	runner := &silentBlobs{}
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: runner, Bounds: testBounds()})
	require.NoError(t, err)
	workspace.SetWriters(workspaces, 2)
	directory := filepath.Join(t.TempDir(), "workspace")
	const taken = "d3/e2/file-101.txt"
	workspace.BeforeWriting(workspaces, func(path string) {
		if path == taken {
			require.NoError(t, os.Mkdir(filepath.Join(directory, taken), 0o750))
		}
	})

	err = ends(t.Context(), t, workspaces, workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit})

	require.ErrorContains(t, err, "create "+taken)
	require.Zero(t, runner.running.Load(), "no git process is left running")
}

// The listing hands the next file to a writer that has failed already: the writer takes it and
// drops it, or the listing would wait for ever.
func TestAFailedWriterStillTakesWhatTheListingHandsIt(t *testing.T) {
	t.Parallel()
	source := newSource(t, "sha1")
	commit := source.commit(map[string]string{"a.txt": "a\n", "b.txt": "b\n", "c.txt": "c\n"}, "")
	runner := &blobReaders{}
	workspaces, err := workspace.New(&workspace.Options{Home: t.TempDir(), Runner: runner, Bounds: testBounds()})
	require.NoError(t, err)
	workspace.SetWriters(workspaces, 1)
	directory := filepath.Join(t.TempDir(), "workspace")
	workspace.BeforeWriting(workspaces, func(path string) {
		switch path {
		case "a.txt":
			require.NoError(t, os.Mkdir(filepath.Join(directory, path), 0o750))
		case "b.txt": // handed out once the writer's cat-file ended with its failure
			for until := time.Now().Add(10 * time.Second); runner.streaming.Load() > 0 && time.Now().Before(until); {
				time.Sleep(time.Millisecond)
			}
		}
	})

	err = ends(t.Context(), t, workspaces, workspace.Preparation{Source: source.gitDirectory(), Directory: directory, Tree: source.treeOf(commit), Commit: commit})

	require.ErrorContains(t, err, "create a.txt")
}
