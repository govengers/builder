package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"
)

func TestTheInstallationIdIsWrittenOnceAndReadByEverySpellingOfItsDirectory(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := installationOf(directory, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	require.NoError(t, uuid.Validate(first))
	again, err := installationOf(filepath.Join(directory, ".", "sub", ".."), wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	require.Equal(t, first, again, "another spelling of the same directory, the same installation")

	for _, content := range []string{"", "not an id\n"} {
		broken := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(broken, installationFile), []byte(content), 0o600))
		var events bytes.Buffer
		replaced, err := installationOf(broken, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}))
		require.NoError(t, err, "an id that never was is replaced")
		require.NoError(t, uuid.Validate(replaced))
		require.Contains(t, events.String(), "startup.installation", "loudly")
		kept, err := installationOf(broken, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
		require.NoError(t, err)
		require.Equal(t, replaced, kept)
	}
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
