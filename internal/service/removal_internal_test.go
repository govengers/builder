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

func TestAnEntrySwappedAtTheLastMomentIsNotTheOneRemoved(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	decided := filepath.Join(data, "runs", "run")
	require.NoError(t, os.MkdirAll(filepath.Join(decided, "workspace"), 0o750))
	inspected, err := os.Lstat(decided)
	require.NoError(t, err)
	other := filepath.Join(data, "other")
	removing := passRemover(t, data, func(string) {
		// Between the decision and the move, a file takes the name.
		require.NoError(t, os.Rename(decided, decided+".moved"))
		require.NoError(t, os.WriteFile(decided, []byte("not decided on"), 0o600))
		require.NoError(t, os.WriteFile(other, nil, 0o600))
	})

	_, err = removing.discard(t.Context(), "runs/run", inspected)

	require.ErrorIs(t, err, errReplaced)
	require.FileExists(t, decided, "what took the name is moved back, never removed")
	require.DirExists(t, filepath.Join(decided+".moved", "workspace"))
}

func TestWhatAStoppedPassLeftInTheTrashGoesWithTheNext(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	removing := passRemover(t, data, nil)
	left := filepath.Join(data, "trash", "01a23c00-0000-7000-8000-000000000000", "workspace")
	require.NoError(t, os.MkdirAll(left, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(left, "file"), []byte("xy"), 0o600))
	kept := filepath.Join(data, "trash", "01a23c00-0000-7000-8000-000000000001"+keptSuffix)
	require.NoError(t, os.WriteFile(kept, nil, 0o600))

	removed, err := removing.emptyTrash(t.Context())

	require.NoError(t, err)
	require.Equal(t, int64(2), removed)
	require.NoDirExists(t, filepath.Dir(left))
	require.FileExists(t, kept, "an entry that was not decided on stays for a person to look at")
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
