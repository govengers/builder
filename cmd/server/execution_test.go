package main

import (
	"bytes"
	"context"
	"fmt"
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
	require.NotEqual(t, uuid.Nil, first)
	again, err := installationOf(filepath.Join(directory, ".", "sub", ".."), wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	require.Equal(t, first, again, "another spelling of the same directory, the same installation")

	for _, content := range []string{"", "not an id\n"} {
		broken := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(broken, installationFile), []byte(content), 0o600))
		var events bytes.Buffer
		replaced, err := installationOf(broken, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: &events}))
		require.NoError(t, err, "an id that never was is replaced")
		require.NotEqual(t, uuid.Nil, replaced)
		require.Contains(t, events.String(), "startup.installation", "loudly")
		kept, err := installationOf(broken, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
		require.NoError(t, err)
		require.Equal(t, replaced, kept)
	}
}

func TestASecondServerOnTheDataDirectoryWaitsForTheFirstOne(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	first, err := lockDataDirectory(t.Context(), directory, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	waiting := make(chan string, 1)
	emitter := wideevent.EmitterFunc(func(event *wideevent.Event) { waiting <- fmt.Sprint(event.FieldsMap()["name"]) })
	second := make(chan error, 1)
	var secondLock *os.File
	go func() {
		var err error
		secondLock, err = lockDataDirectory(t.Context(), directory, emitter)
		second <- err
	}()
	require.Equal(t, "startup.data_lock", <-waiting, "the second server says it waits, a standby (B81)")
	select {
	case err := <-second:
		t.Fatalf("the second server took the data directory while the first held it: %v", err)
	default:
	}
	require.NoError(t, first.Close(), "the first server ends")
	require.NoError(t, <-second, "the lock goes with the server that held it, to the one that waited")
	require.NoError(t, secondLock.Close())

	stopping, stop := context.WithCancel(t.Context())
	held, err := lockDataDirectory(t.Context(), directory, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: io.Discard}))
	require.NoError(t, err)
	stop()
	_, err = lockDataDirectory(stopping, directory, wideevent.EmitterFunc(func(*wideevent.Event) {}))
	require.ErrorIs(t, err, context.Canceled, "a standby stopped while it waits ends its start")
	require.NoError(t, held.Close())
}
