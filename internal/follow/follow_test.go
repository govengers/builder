package follow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/follow"
)

const (
	runID  = "0195f2a4-7c1e-7b8a-9d3f-2a1b3c4d5e6f"
	apiKey = "builder_test-key"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestFollowWritesTheLogAndAnswersTheEndFrame(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		require.Equal(t, int64(0), offset)
		sendBinary(t, connection, "building\n")
		sendText(t, connection, `{"type":"progress","note":"a frame type this client does not know"}`)
		sendBinary(t, connection, "ok\n")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 12})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, nil)

	require.NoError(t, err)
	require.Equal(t, "building\nok\n", output.String())
	require.Equal(t, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 12}, end)
	require.Equal(t, []string{"Bearer " + apiKey}, server.authorizations())
}

func TestFollowStartsAtTheGivenOffset(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		require.Equal(t, int64(100), offset)
		sendBinary(t, connection, "tail\n")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "red", ExitCode: new(1), Offset: 105})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 100, &output, nil)

	require.NoError(t, err)
	require.Equal(t, "tail\n", output.String())
	require.Equal(t, "red", end.Verdict)
}

func TestFollowResumesAfterADroppedConnection(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		switch offset {
		case 0:
			sendBinary(t, connection, "hello ")
			_ = connection.UnderlyingConn().Close() // dropped mid-stream, no close frame
		case 6:
			sendBinary(t, connection, "world\n")
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 12})
		default:
			t.Errorf("unexpected offset %d", offset)
		}
	})
	var output bytes.Buffer
	var connections []connection

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, recordConnections(&connections))

	require.NoError(t, err)
	require.Equal(t, "hello world\n", output.String())
	require.Equal(t, "green", end.Verdict)
	require.Equal(t, []int64{0, 6}, server.offsets())
	require.Equal(t, []connection{{offset: 0, attempt: 1}, {offset: 6, attempt: 2}}, connections, "each connection is told, the resumed one at the offset reached")
}

// connection is one call of follow.Connected.
type connection struct {
	offset  int64
	attempt int
}

func recordConnections(connections *[]connection) follow.Connected {
	return func(offset int64, attempt int) {
		*connections = append(*connections, connection{offset: offset, attempt: attempt})
	}
}

func TestFollowNeverReadsAVerdictFromAClosedConnection(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		if offset == 0 {
			sendBinary(t, connection, "partial\n")
			closeNormally(t, connection)
			return
		}
		sendEnd(t, connection, follow.End{State: "cancelled", Verdict: "", ExitCode: nil, Offset: 8})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, nil)

	require.NoError(t, err)
	require.Equal(t, follow.End{State: "cancelled", Offset: 8}, end)
	require.Equal(t, []int64{0, 8}, server.offsets(), "a normal close without an end frame is resumed")
}

func TestFollowResumesWhenTheEndFrameIsAheadOfTheBytes(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		if offset == 0 {
			sendBinary(t, connection, "abc")
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 6})
			return
		}
		sendBinary(t, connection, "def")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 6})
	})
	var output bytes.Buffer

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, nil)

	require.NoError(t, err)
	require.Equal(t, "abcdef", output.String())
	require.Equal(t, []int64{0, 3}, server.offsets())
}

func TestFollowGivesUpASilentConnectionAtTheIdleDeadline(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		if attempt == 0 {
			waitForClient(connection) // falls silent: no data, no ping
			return
		}
		sendBinary(t, connection, "late\n")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 5})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, nil)

	require.NoError(t, err)
	require.Equal(t, "late\n", output.String())
	require.Equal(t, "green", end.Verdict)
	require.Equal(t, []int64{0, 0}, server.offsets())
}

func TestFollowKeepsAConnectionThatPings(t *testing.T) {
	const idleTimeout = 250 * time.Millisecond
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		// A ping every 25 ms for three idle timeouts: each ping pushes the deadline out. The gap
		// between pings is a tenth of the deadline, so a runner busy under -race, which can hold
		// a goroutine back for tens of milliseconds, does not let the deadline pass by accident.
		ticker := time.NewTicker(idleTimeout / 10)
		defer ticker.Stop()
		for silentSince := time.Now(); time.Since(silentSince) < 3*idleTimeout; <-ticker.C {
			if connection.WriteControl(websocket.PingMessage, []byte("ping"), time.Now().Add(time.Second)) != nil {
				return // the follower gave the connection up; the assertions below say so
			}
		}
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 0})
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, MaximumAttempts: 3, InitialBackoff: time.Millisecond, IdleTimeout: idleTimeout})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, nil)

	require.NoError(t, err)
	require.Equal(t, []int64{0}, server.offsets(), "one connection: pings kept it alive")
}

func TestFollowGivesUpAfterTheMaximumAttempts(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		waitForClient(connection)
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, &bytes.Buffer{}, nil)

	require.ErrorContains(t, err, "gave up after 3 attempts at offset 0")
	require.Len(t, server.offsets(), 3)
}

func TestFollowStopsAtARefusedHandshake(t *testing.T) {
	testCases := []struct {
		name   string
		status int
	}{
		{name: "unauthorized", status: http.StatusUnauthorized},
		{name: "unknown run", status: http.StatusNotFound},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var attempts atomic.Int32
			testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				attempts.Add(1)
				writer.WriteHeader(testCase.status)
			}))
			t.Cleanup(testServer.Close)
			follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey, InitialBackoff: time.Millisecond})
			require.NoError(t, err)

			_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, nil)

			require.ErrorIs(t, err, follow.ErrRefused)
			require.ErrorContains(t, err, strconv.Itoa(testCase.status))
			require.Equal(t, int32(1), attempts.Load())
		})
	}
}

func TestFollowRetriesAnUnavailableServer(t *testing.T) {
	var attempts atomic.Int32
	upgrader := websocket.Upgrader{}
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		attempts.Add(1)
		if attempts.Load() == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		connection, err := upgrader.Upgrade(writer, request, nil)
		require.NoError(t, err)
		defer func() { _ = connection.Close() }()
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "errored", ExitCode: nil, Offset: 0})
	}))
	t.Cleanup(testServer.Close)
	follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey, InitialBackoff: time.Millisecond})
	require.NoError(t, err)

	var connections []connection

	end, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, recordConnections(&connections))

	require.NoError(t, err)
	require.Equal(t, "errored", end.Verdict)
	require.Equal(t, int32(2), attempts.Load())
	require.Equal(t, []connection{{offset: 0, attempt: 2}}, connections, "a refused handshake opened no connection, but counts as an attempt")
}

func TestFollowStopsWhenTheContextEnds(t *testing.T) {
	started := make(chan struct{})
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendBinary(t, connection, "running\n")
		close(started)
		waitForClient(connection)
	})
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-started
		cancel()
	}()

	_, err := newFollower(t, server).Follow(ctx, runID, 0, &bytes.Buffer{}, nil)

	require.ErrorIs(t, err, context.Canceled)
}

func TestFollowCopiesALogReplayedAsOneLargeFrame(t *testing.T) {
	const logBytes = 16 << 20 // the largest log B71 keeps
	// Built before the server runs: building 16 MiB inside the handler kept the connection silent
	// past the idle deadline on a slow runner under -race, and the follower rightly gave it up.
	replay := bytes.Repeat([]byte("x"), logBytes)
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		if connection.WriteMessage(websocket.BinaryMessage, replay) != nil {
			return // the follower gave the connection up; its own assertions report why
		}
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: logBytes})
	})
	counter := &countingWriter{}
	// The test is about the frame's size, not the idle deadline: a deadline for a busy runner.
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, MaximumAttempts: 1, IdleTimeout: 30 * time.Second})
	require.NoError(t, err)

	end, err := follower.Follow(t.Context(), runID, 0, counter, nil)

	require.NoError(t, err)
	require.Equal(t, int64(logBytes), counter.written)
	require.Equal(t, "green", end.Verdict)
	require.Len(t, server.offsets(), 1)
}

func TestFollowStopsAtATextFrameThatIsNoJSON(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendText(t, connection, `{"type":"end",`)
		waitForClient(connection)
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, &bytes.Buffer{}, nil)

	require.ErrorIs(t, err, follow.ErrProtocol)
	require.Len(t, server.offsets(), 1, "a protocol error is not retried")
}

func TestFollowStopsWhenTheLogCannotBeWritten(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendBinary(t, connection, "line\n")
		waitForClient(connection)
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, failingWriter{}, nil)

	require.ErrorContains(t, err, "write the log: disk full")
	require.Len(t, server.offsets(), 1)
}

type countingWriter struct{ written int64 }

func (c *countingWriter) Write(data []byte) (int, error) {
	c.written += int64(len(data))
	return len(data), nil
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestFollowStopsAtAPolicyViolationClose(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		message := websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "offset beyond the log")
		_ = connection.WriteControl(websocket.CloseMessage, message, time.Now().Add(time.Second)) // the follower reports what arrived
		waitForClient(connection)
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 1<<20, &bytes.Buffer{}, nil)

	require.ErrorIs(t, err, follow.ErrRefused)
	require.ErrorContains(t, err, "offset beyond the log")
	require.Len(t, server.offsets(), 1, "a final no is not asked again")
}

func TestNewRefusesAnInvalidServer(t *testing.T) {
	_, err := follow.New(&follow.Options{ServerURL: "ftp://example.com", APIKey: apiKey})
	require.ErrorContains(t, err, "not http or https")
	_, err = follow.New(&follow.Options{ServerURL: "https://example.com"})
	require.ErrorContains(t, err, "APIKey is required")
}

// logServer serves B72's stream: it checks the path and hands every connection with its offset
// to serve.
type logServer struct {
	server   *httptest.Server
	mutex    sync.Mutex
	received []int64
	keys     []string
}

func newLogServer(t *testing.T, serve func(connection *websocket.Conn, offset int64, attempt int)) *logServer {
	t.Helper()
	logs := &logServer{}
	upgrader := websocket.Upgrader{}
	logs.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/api/v1/runs/"+runID+"/log" {
			http.NotFound(writer, request)
			return
		}
		offset, err := strconv.ParseInt(request.URL.Query().Get("offset"), 10, 64)
		require.NoError(t, err)
		attempt := logs.record(offset, request.Header.Get("Authorization"))
		connection, err := upgrader.Upgrade(writer, request, nil)
		require.NoError(t, err)
		defer func() { _ = connection.Close() }()
		serve(connection, offset, attempt)
	}))
	t.Cleanup(logs.server.Close)
	return logs
}

// record notes a connection and answers its number, 0 for the first.
func (l *logServer) record(offset int64, authorization string) int {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.received = append(l.received, offset)
	l.keys = append(l.keys, authorization)
	return len(l.received) - 1
}

func (l *logServer) offsets() []int64 {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return append([]int64(nil), l.received...)
}

func (l *logServer) authorizations() []string {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return append([]string(nil), l.keys...)
}

func newFollower(t *testing.T, server *logServer) *follow.Follower {
	t.Helper()
	follower, err := follow.New(&follow.Options{
		ServerURL:       server.server.URL,
		APIKey:          apiKey,
		MaximumAttempts: 3,
		InitialBackoff:  time.Millisecond,
		MaximumBackoff:  5 * time.Millisecond,
		IdleTimeout:     100 * time.Millisecond,
	})
	require.NoError(t, err)
	return follower
}

func sendBinary(t *testing.T, connection *websocket.Conn, data string) {
	t.Helper()
	require.NoError(t, connection.WriteMessage(websocket.BinaryMessage, []byte(data)))
}

func sendText(t *testing.T, connection *websocket.Conn, data string) {
	t.Helper()
	require.NoError(t, connection.WriteMessage(websocket.TextMessage, []byte(data)))
}

func sendEnd(t *testing.T, connection *websocket.Conn, end follow.End) {
	t.Helper()
	frame, err := json.Marshal(map[string]any{"type": "end", "state": end.State, "verdict": end.Verdict, "exitCode": end.ExitCode, "offset": end.Offset})
	require.NoError(t, err)
	sendText(t, connection, string(frame))
	closeNormally(t, connection)
}

func closeNormally(t *testing.T, connection *websocket.Conn) {
	t.Helper()
	message := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	require.NoError(t, connection.WriteControl(websocket.CloseMessage, message, time.Now().Add(time.Second)))
}

// waitForClient blocks until the client closes the connection.
func waitForClient(connection *websocket.Conn) {
	for {
		if _, _, err := connection.ReadMessage(); err != nil {
			return
		}
	}
}

// The end frame's timedOut is read from the wire by its name (B132).
func TestFollowReadsATimeoutFromTheEndFrame(t *testing.T) {
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendText(t, connection, `{"type":"end","state":"finished","verdict":"red","timedOut":true,"offset":0}`)
	})

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &bytes.Buffer{}, nil)

	require.NoError(t, err)
	require.True(t, end.TimedOut)
}
