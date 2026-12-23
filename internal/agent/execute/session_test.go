package execute_test

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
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

	require.NoError(t, session.Send(protocol.Job{Command: []string{"true"}}, time.Now().Add(time.Second)))
	frame, err := protocol.ReadFrame(connection)
	require.NoError(t, err)
	require.Equal(t, protocol.TypeJob, frame.Type)
	send(t, connection, protocol.Exited{Status: 3, At: time.Now(), Evidence: unread})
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
	send(t, runner(t, path), protocol.Exited{Status: 0, At: time.Now(), Evidence: unread})
	_, err = wrong.Accept(context.Background(), time.Now().Add(5*time.Second))
	require.ErrorIs(t, err, protocol.ErrBroken)
}

// A runner that connects and sends no hello is refused by the deadline, and at once when the
// context ends; a runner that stops reading fails a write by its deadline (B87).
func TestASessionBoundsTheHelloAndEveryWrite(t *testing.T) {
	t.Parallel()
	path := filepath.Join(shortDirectory(t), "agent.sock")
	session, err := execute.Listen(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	runner(t, path) // silent
	began := time.Now()
	_, err = session.Accept(t.Context(), time.Now().Add(100*time.Millisecond))
	require.Error(t, err)
	require.Less(t, time.Since(began), 5*time.Second)

	path = filepath.Join(shortDirectory(t), "agent.sock")
	session, err = execute.Listen(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	runner(t, path)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	_, err = session.Accept(ctx, time.Now().Add(time.Minute))
	require.Error(t, err, "the context's end interrupts the wait for the hello")

	path = filepath.Join(shortDirectory(t), "agent.sock")
	session, err = execute.Listen(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	connection := runner(t, path)
	send(t, connection, protocol.Hello{Version: protocol.Version, PID: 1})
	_, err = session.Accept(t.Context(), time.Now().Add(5*time.Second))
	require.NoError(t, err)
	large := protocol.Job{Command: []string{strings.Repeat("x", 60<<10)}} // the runner never reads
	began = time.Now()
	for err == nil && time.Since(began) < 10*time.Second {
		err = session.Send(large, time.Now().Add(100*time.Millisecond))
	}
	require.ErrorIs(t, err, os.ErrDeadlineExceeded, "a full socket buffer fails the write by its deadline")
}

// A panic while the runner's frames are read ends the session's reading, never the agent: Ended
// closes and Err says so (CON-001).
func TestAPanicInTheReaderEndsTheSession(t *testing.T) {
	t.Parallel()
	path := filepath.Join(shortDirectory(t), "agent.sock")
	session, err := execute.Listen(path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = session.Close() })
	session.SetDecode(func(frame protocol.Frame) (protocol.Message, error) {
		if frame.Type == protocol.TypeHello {
			return protocol.DecodeFromRunner(frame)
		}
		panic("a decoder's bug")
	})
	connection := runner(t, path)
	send(t, connection, protocol.Hello{Version: protocol.Version, PID: 1})
	_, err = session.Accept(t.Context(), time.Now().Add(5*time.Second))
	require.NoError(t, err)
	send(t, connection, protocol.Output("x"))
	select {
	case <-session.Ended():
	case <-time.After(5 * time.Second):
		t.Fatal("the session did not end")
	}
	require.ErrorIs(t, session.Err(), protocol.ErrBroken)
	require.ErrorContains(t, session.Err(), "a decoder's bug")
}

// A Close between Accept taking the runner's connection and publishing it closes that connection:
// Accept answers an error and starts no reader after the shutdown.
func TestACloseDuringAcceptClosesTheConnection(t *testing.T) {
	t.Parallel()
	path := filepath.Join(shortDirectory(t), "agent.sock")
	session, err := execute.Listen(path)
	require.NoError(t, err)
	session.SetAccepted(func() { _ = session.Close() })
	connection := runner(t, path)
	send(t, connection, protocol.Hello{Version: protocol.Version, PID: 1})
	_, err = session.Accept(t.Context(), time.Now().Add(5*time.Second))
	require.ErrorContains(t, err, "closed")
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = connection.Read(make([]byte, 1))
	// an end or, on Linux with the hello still unread, a reset: never a wait to the deadline
	require.Error(t, err, "the runner sees its connection end")
	require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the runner sees its connection end")
}

// A runner of another protocol version is refused at its hello, an older one (3, before its
// evidence carried the load, B133) as a newer one.
func TestASessionRefusesAnotherProtocolVersion(t *testing.T) {
	t.Parallel()
	require.Equal(t, 4, protocol.Version)
	for _, version := range []int{protocol.Version - 1, protocol.Version + 1} {
		path := filepath.Join(shortDirectory(t), "agent.sock")
		session, err := execute.Listen(path)
		require.NoError(t, err)
		t.Cleanup(func() { _ = session.Close() })
		connection := runner(t, path)
		send(t, connection, protocol.Hello{Version: version, PID: 1})
		_, err = session.Accept(t.Context(), time.Now().Add(5*time.Second))
		require.ErrorIs(t, err, protocol.ErrBroken, "version %d", version)
	}
}
