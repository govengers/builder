package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestADirectorySwappedAfterItsDecisionIsNotTheOneRemoved(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	decided := filepath.Join(parent, "run")
	require.NoError(t, os.MkdirAll(filepath.Join(decided, "workspace"), 0o750))
	root, err := os.OpenRoot(parent)
	require.NoError(t, err)
	defer func() { _ = root.Close() }()
	directory, inspected, err := remover{}.openDirectory(root, "run", true)
	require.NoError(t, err)
	defer func() { _ = directory.Close() }()
	// After the decision, another directory takes the name.
	require.NoError(t, os.Rename(decided, decided+".moved"))
	require.NoError(t, os.Mkdir(decided, 0o750))
	other := filepath.Join(decided, "other")
	require.NoError(t, os.WriteFile(other, []byte("not decided on"), 0o600))

	_, err = remover{}.removeOpened(t.Context(), root, "run", directory, inspected)

	require.ErrorIs(t, err, errReplaced)
	require.FileExists(t, other, "the directory that took the name is left alone")
	require.NoDirExists(t, filepath.Join(decided+".moved", "workspace"), "the decided directory was emptied through its handle")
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
