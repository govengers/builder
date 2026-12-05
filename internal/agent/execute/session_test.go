package execute_test

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/runner/protocol"
)

// shortDirectory is a directory whose socket paths fit a unix address on every platform.
func shortDirectory(t *testing.T) string {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "x") //nolint:usetesting // t.TempDir's paths can pass a unix socket's 104 bytes
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	return directory
}

// runner dials the session's socket and plays the runner's side.
func runner(t *testing.T, path string) net.Conn {
	t.Helper()
	connection, err := (&net.Dialer{}).DialContext(t.Context(), "unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	return connection
}

func send(t *testing.T, connection net.Conn, message protocol.Message) {
	t.Helper()
	frame, err := protocol.Encode(message)
	require.NoError(t, err)
	require.NoError(t, protocol.WriteFrame(connection, frame))
}

// The agent accepts the runner's first connection only, removes the socket, and reads the
// runner's frames in order until the connection ends (B87).
func TestASessionTakesTheFirstRunnerAndItsFrames(t *testing.T) {
	t.Parallel()
	path := filepath.Join(shortDirectory(t), "agent.sock")
	session, err := execute.Listen(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	connection := runner(t, path)
	send(t, connection, protocol.Hello{Version: protocol.Version, PID: 1})

	hello, err := session.Accept(t.Context(), time.Now().Add(5*time.Second))
	require.NoError(t, err)
	require.Equal(t, 1, hello.PID)
	_, err = os.Stat(path)
	require.ErrorIs(t, err, os.ErrNotExist, "the socket's file goes with the listener")
	_, err = (&net.Dialer{}).DialContext(t.Context(), "unix", path)
	require.Error(t, err, "no second runner")

	require.NoError(t, session.Send(protocol.Job{Command: []string{"true"}}))
	frame, err := protocol.ReadFrame(connection)
	require.NoError(t, err)
	require.Equal(t, protocol.TypeJob, frame.Type)
	send(t, connection, protocol.Exited{Status: 3, At: time.Now()})
	require.Equal(t, 3, (<-session.Messages()).(protocol.Exited).Status)
	require.NoError(t, connection.Close())
	<-session.Ended()
	require.ErrorIs(t, session.Err(), io.EOF)
}

// A runner that does not connect in time, or whose first frame is no hello, is refused.
func TestASessionRefusesNoRunnerAndAWrongFirstFrame(t *testing.T) {
	t.Parallel()
	session, err := execute.Listen(filepath.Join(shortDirectory(t), "agent.sock"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	_, err = session.Accept(t.Context(), time.Now().Add(50*time.Millisecond))
	require.Error(t, err)

	path := filepath.Join(shortDirectory(t), "agent.sock")
	wrong, err := execute.Listen(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wrong.Close() })
	send(t, runner(t, path), protocol.Exited{Status: 0, At: time.Now()})
	_, err = wrong.Accept(context.Background(), time.Now().Add(5*time.Second))
	require.ErrorIs(t, err, protocol.ErrBroken)
}
