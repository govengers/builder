package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// passRemover is the remover of a pass over the data directory data, with its trash.
func passRemover(t *testing.T, data string, beforeMove func(path string)) remover {
	t.Helper()
	root, err := os.OpenRoot(data)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	removing, err := remover{beforeMove: beforeMove}.within(root)
	require.NoError(t, err)
	t.Cleanup(func() { _ = removing.close() })
	return removing
}

func TestAnEntrySwappedAtTheLastMomentIsQuarantinedNeverRemoved(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	decided := filepath.Join(data, "runs", "run")
	require.NoError(t, os.MkdirAll(filepath.Join(decided, "workspace"), 0o750))
	inspected, err := os.Lstat(decided)
	require.NoError(t, err)
	removing := passRemover(t, data, func(string) {
		// Between the decision and the move, a file takes the name.
		require.NoError(t, os.Rename(decided, decided+".moved"))
		require.NoError(t, os.WriteFile(decided, []byte("not decided on"), 0o600))
	})

	_, err = removing.discard(t.Context(), "runs/run", inspected)

	require.ErrorIs(t, err, errReplaced)
	quarantined, err := filepath.Glob(filepath.Join(data, "trash", "*"+quarantineSuffix))
	require.NoError(t, err)
	require.Len(t, quarantined, 1, "what took the name is quarantined, never moved back over a name another may hold")
	content, err := os.ReadFile(quarantined[0])
	require.NoError(t, err)
	require.Equal(t, "not decided on", string(content))
	require.DirExists(t, filepath.Join(decided+".moved", "workspace"))
}

func TestWhatAStoppedPassLeftInTheTrashIsSettledByTheNext(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	removing := passRemover(t, data, nil)
	trash := filepath.Join(data, "trash")
	removable := filepath.Join(trash, "01a23c00-0000-7000-8000-000000000000", "workspace")
	require.NoError(t, os.MkdirAll(removable, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(removable, "file"), []byte("xy"), 0o600))
	// A pass moved an entry in and stopped before its check: its identity is in its name.
	staged := filepath.Join(data, "staged")
	require.NoError(t, os.WriteFile(staged, []byte("abc"), 0o600))
	information, err := os.Lstat(staged)
	require.NoError(t, err)
	matching, err := pendingName(information)
	require.NoError(t, err)
	require.NoError(t, os.Rename(staged, filepath.Join(trash, matching)))
	// And one whose entry was swapped before the move: another identity than its name's.
	mismatching := pendingPrefix + "01a23c00-0000-7000-8000-000000000002-1-1"
	require.NoError(t, os.WriteFile(filepath.Join(trash, mismatching), []byte("not decided on"), 0o600))
	kept := filepath.Join(trash, "01a23c00-0000-7000-8000-000000000001"+quarantineSuffix)
	require.NoError(t, os.WriteFile(kept, nil, 0o600))

	removed, quarantined, err := removing.emptyTrash(t.Context())

	require.ErrorIs(t, err, errReplaced)
	require.Equal(t, int64(5), removed, "the removable entry and the matching pending one go")
	require.Equal(t, 2, quarantined)
	require.NoDirExists(t, filepath.Dir(removable))
	require.NoFileExists(t, filepath.Join(trash, matching))
	require.FileExists(t, kept, "a quarantined entry stays for an operator")
	require.FileExists(t, filepath.Join(trash, "01a23c00-0000-7000-8000-000000000002"+quarantineSuffix))
}

func TestDirectoriesWithModeZeroAtSeveralDepthsAreRemoved(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	deepest := filepath.Join(parent, "workspace", "a", "b", "c")
	require.NoError(t, os.MkdirAll(deepest, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(deepest, "file"), []byte("x"), 0o600))
	for _, directory := range []string{deepest, filepath.Dir(deepest), filepath.Join(parent, "workspace", "a"), filepath.Join(parent, "workspace")} {
		require.NoError(t, os.Chmod(directory, 0o000))
	}
	root, err := os.OpenRoot(parent)
	require.NoError(t, err)
	defer func() { _ = root.Close() }()

	removed, err := remover{}.remove(t.Context(), root, "workspace")

	require.NoError(t, err)
	require.Equal(t, int64(1), removed)
	require.NoDirExists(t, filepath.Join(parent, "workspace"), "a sandbox's mode 000 directories go too")
}

func TestARemovalStopsWithItsContext(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	for _, name := range []string{"a", "b"} {
		require.NoError(t, os.MkdirAll(filepath.Join(parent, "tree", name), 0o750))
	}
	root, err := os.OpenRoot(parent)
	require.NoError(t, err)
	defer func() { _ = root.Close() }()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = remover{}.remove(ctx, root, "tree")
	require.ErrorIs(t, err, context.Canceled)
	_, err = remover{}.size(ctx, root, "tree")
	require.ErrorIs(t, err, context.Canceled)
}

func TestAPassThatRanOutOfTimeAfterAFailureIsPartial(t *testing.T) {
	t.Parallel()
	failure := errors.New("a directory could not be removed")
	cases := []struct {
		stepping, failures error
		result             string
		failed             bool
	}{
		{nil, nil, passCompleted, false},
		{context.DeadlineExceeded, nil, passLimited, false},
		{context.DeadlineExceeded, failure, passPartial, true},
		{nil, failure, passPartial, true},
		{errors.New("the record is down"), nil, passFailed, true},
	}
	for _, testCase := range cases {
		result, err := classify(t.Context(), testCase.stepping, testCase.failures)
		require.Equal(t, testCase.result, result)
		require.Equal(t, testCase.failed, err != nil, testCase.result)
	}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	result, err := classify(stopped, nil, failure)
	require.Equal(t, passStopped, result)
	require.ErrorIs(t, err, context.Canceled)
}
