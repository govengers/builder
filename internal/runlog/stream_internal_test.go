package runlog

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// Size answers while a write is stalled on the disk: an agent's hello reads it (B86). A pipe
// nobody reads stands in for the stalled disk.
func TestSizeAnswersWhileAWriteIsStalled(t *testing.T) {
	t.Parallel()
	logs, err := New(&Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	run := uuid.New()
	logWriter := &Writer{logs: logs, log: keyOf(run, 1), file: writer, head: HeadBytes, tail: newWindow(TailBytes)}
	logWriter.written.Store(5)
	writing := make(chan struct{})
	go func() {
		defer close(writing)
		_, _ = logWriter.Write(make([]byte, 4<<20)) // far past a pipe's buffer: stalls until the reader goes
	}()
	_, err = reader.Read(make([]byte, 1)) // the write is under way, and stays stalled with megabytes to go
	require.NoError(t, err)
	answered := make(chan int64)
	go func() { answered <- logWriter.Size() }()
	select {
	case size := <-answered:
		require.GreaterOrEqual(t, size, int64(5))
	case <-time.After(5 * time.Second):
		t.Fatal("Size waited for the stalled write")
	}
	require.NoError(t, reader.Close()) // the write fails and returns
	<-writing
	require.NoError(t, writer.Close())
}

// A run's directory removed between its creation and its log's (an agent removing the empty
// directory of the run's older fence) is made again: the newer fence's log opens (B89).
func TestALogOpensWhenItsDirectoryWentInBetween(t *testing.T) {
	t.Parallel()
	logs, err := New(&Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	run := uuid.New()
	removals := 0
	logs.made = func() {
		if removals < 2 {
			removals++
			require.NoError(t, os.Remove(logs.Directory(run))) // empty: the older fence's last file went
		}
	}
	writer, err := logs.Create(run)
	require.NoError(t, err)
	require.Equal(t, 2, removals)
	_, err = writer.Write([]byte("the newer fence"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
}
