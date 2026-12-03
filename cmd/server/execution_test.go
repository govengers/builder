package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestTheInstallationIdIsWrittenOnceAndReadByEverySpellingOfItsDirectory(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := installationOf(directory)
	require.NoError(t, err)
	require.NoError(t, uuid.Validate(first))
	again, err := installationOf(filepath.Join(directory, ".", "sub", ".."))
	require.NoError(t, err)
	require.Equal(t, first, again, "another spelling of the same directory, the same installation")

	broken := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(broken, installationFile), []byte("not an id\n"), 0o600))
	_, err = installationOf(broken)
	require.Error(t, err)
}

func TestOneServerAtATimeUsesADataDirectory(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := lockDataDirectory(directory)
	require.NoError(t, err)
	_, err = lockDataDirectory(directory)
	require.ErrorContains(t, err, "another builder server uses the data directory")
	require.NoError(t, first.Close())
	again, err := lockDataDirectory(directory)
	require.NoError(t, err, "the lock goes with the server that held it")
	require.NoError(t, again.Close())
}
