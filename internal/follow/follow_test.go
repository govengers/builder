package follow_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/patience"
)

const (
	runID  = "0195f2a4-7c1e-7b8a-9d3f-2a1b3c4d5e6f"
	apiKey = "builder_test-key"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestFollowWritesTheLogAndAnswersTheEndFrame(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		require.Equal(t, int64(0), offset)
		sendBinary(t, connection, "building\n")
		sendText(t, connection, `{"type":"progress","note":"a frame type this client does not know"}`)
		sendBinary(t, connection, "ok\n")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 12})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "building\nok\n", output.String())
	require.Equal(t, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 12}, end)
	require.Equal(t, []string{"Bearer " + apiKey}, server.authorizations())
}

func TestFollowStartsAtTheGivenOffset(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		require.Equal(t, int64(100), offset)
		sendBinary(t, connection, "tail\n")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "red", ExitCode: new(1), Offset: 105})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 100, &output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "tail\n", output.String())
	require.Equal(t, "red", end.Verdict)
}

func TestFollowResumesAfterADroppedConnection(t *testing.T) {
	t.Parallel()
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

func recordConnections(connections *[]connection) follow.Events {
	return follow.Events{Connected: func(offset int64, attempt int) {
		*connections = append(*connections, connection{offset: offset, attempt: attempt})
	}}
}

func TestFollowNeverReadsAVerdictFromAClosedConnection(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		if offset == 0 {
			sendBinary(t, connection, "partial\n")
			closeNormally(t, connection)
			return
		}
		sendEnd(t, connection, follow.End{State: "cancelled", Verdict: "", ExitCode: nil, Offset: 8})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, follow.End{State: "cancelled", Offset: 8}, end)
	require.Equal(t, []int64{0, 8}, server.offsets(), "a normal close without an end frame is resumed")
}

func TestFollowResumesWhenTheEndFrameIsAheadOfTheBytes(t *testing.T) {
	t.Parallel()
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

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "abcdef", output.String())
	require.Equal(t, []int64{0, 3}, server.offsets())
}

func TestFollowGivesUpASilentConnectionAtTheIdleDeadline(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		if attempt == 0 {
			deaf(connection) // falls silent: no data, no ping, no pong
			return
		}
		sendBinary(t, connection, "late\n")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 5})
	})
	var output bytes.Buffer

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "late\n", output.String())
	require.Equal(t, "green", end.Verdict)
	require.Equal(t, []int64{0, 0}, server.offsets())
}

func TestFollowKeepsAConnectionThatPings(t *testing.T) {
	t.Parallel()
	const idleTimeout = livingBound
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
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, []int64{0}, server.offsets(), "one connection: pings kept it alive")
}

func TestFollowGivesUpAfterTheMaximumAttempts(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		deaf(connection)
	})

	// no connection here is to live, so the idle timeout is short
	follower, err := follow.New(&follow.Options{
		ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: 100 * time.Millisecond,
		Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond, MaximumBackoff: 5 * time.Millisecond},
	})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "gave up after 3 attempts at offset 0")
	require.Len(t, server.offsets(), 3)
}

func TestFollowStopsAtARefusedHandshake(t *testing.T) {
	t.Parallel()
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
			follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey, Limits: patience.Limits{InitialBackoff: time.Millisecond}})
			require.NoError(t, err)

			_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

			require.ErrorIs(t, err, follow.ErrRefused)
			require.ErrorContains(t, err, strconv.Itoa(testCase.status))
			require.Equal(t, int32(1), attempts.Load())
		})
	}
}

// A server that does not know a unit's or a build's log answers 404 without naming the kind of
// log: the command says that the server is older instead of following something else (B128).
func TestFollowNamesAServerWithoutTheUnitsLog(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name  string
		unit  follow.Unit
		known bool
	}{
		{name: "older server, unit", unit: follow.Unit{Name: "a"}},
		{name: "older server, build", unit: follow.Unit{Build: true}},
		{name: "unknown unit", unit: follow.Unit{Name: "a"}, known: true},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				if testCase.known {
					writer.Header().Set("Builder-Log", "unit")
				}
				writer.WriteHeader(http.StatusNotFound)
			}))
			t.Cleanup(testServer.Close)
			follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey, Limits: patience.Limits{InitialBackoff: time.Millisecond}, Unit: testCase.unit})
			require.NoError(t, err)

			_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

			require.ErrorIs(t, err, follow.ErrRefused)
			require.Equal(t, !testCase.known, errors.Is(err, follow.ErrOlderServer))
		})
	}
}

// A reader that comes back names the attempt and the log's generation its stream opened with,
// whatever came since; a log that began anew is said once and read from its beginning (B128).
func TestFollowResumesTheLogItBeganWith(t *testing.T) {
	t.Parallel()
	var mutex sync.Mutex
	var asked []string
	upgrader := websocket.Upgrader{}
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		query := request.URL.Query()
		mutex.Lock()
		asked = append(asked, query.Get("attempt")+" "+query.Get("generation")+" "+query.Get("offset"))
		connections := len(asked)
		mutex.Unlock()
		connection, err := upgrader.Upgrade(writer, request, nil)
		require.NoError(t, err)
		defer func() { _ = connection.Close() }()
		switch connections {
		case 1:
			sendText(t, connection, `{"type":"opened","attempt":2,"generation":0}`)
			sendBinary(t, connection, "hello ")
			_ = connection.UnderlyingConn().Close()
		case 2:
			sendText(t, connection, `{"type":"opened","attempt":2,"generation":1,"restarted":true}`)
			sendBinary(t, connection, "again\n")
			sendEnd(t, connection, follow.End{Kind: "unit", State: "finished", Verdict: "green", Offset: 6})
		}
	}))
	t.Cleanup(testServer.Close)
	follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey, Limits: patience.Limits{InitialBackoff: time.Millisecond}, Unit: follow.Unit{Name: "a"}})
	require.NoError(t, err)
	var output bytes.Buffer

	_, err = follower.Follow(t.Context(), runID, 0, &output, follow.Events{})
	require.NoError(t, err)

	mutex.Lock()
	defer mutex.Unlock()
	require.Equal(t, []string{"  0", "2 0 6"}, asked)
	require.Equal(t, "hello \n[builder] the unit was taken back from its agent: the log above is not whole. The next agent's follows from its beginning\nagain\n", output.String())
}

// The bytes of a log that began anew count as progress although the offset is below the one
// before: the patience starts again with them (B128).
func TestFollowStartsThePatienceAgainWithALogThatBeganAnew(t *testing.T) {
	t.Parallel()
	const bound, away = 6 * time.Second, 4 * time.Second // two absences together outlast the patience
	var streams atomic.Int32
	var mutex sync.Mutex
	var dropped time.Time
	upgrader := websocket.Upgrader{}
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mutex.Lock()
		defer mutex.Unlock()
		if !dropped.IsZero() && time.Since(dropped) < away {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		connection, err := upgrader.Upgrade(writer, request, nil)
		if !assert.NoError(t, err) {
			return
		}
		defer func() { _ = connection.Close() }()
		switch streams.Add(1) {
		case 1:
			sendText(t, connection, `{"type":"opened","attempt":1,"generation":0}`)
			sendBinary(t, connection, "a long first log\n")
		case 2:
			sendText(t, connection, `{"type":"opened","attempt":1,"generation":1,"restarted":true}`)
			sendBinary(t, connection, "anew\n")
		default:
			sendEnd(t, connection, follow.End{Kind: "unit", State: "finished", Verdict: "green", Offset: 5})
			return
		}
		dropped = time.Now()
		_ = connection.UnderlyingConn().Close()
	}))
	t.Cleanup(testServer.Close)
	follower, err := follow.New(&follow.Options{
		ServerURL: testServer.URL, APIKey: apiKey, Unit: follow.Unit{Name: "a"},
		Limits: patience.Limits{Patience: bound, InitialBackoff: 10 * time.Millisecond, MaximumBackoff: 200 * time.Millisecond},
	})
	require.NoError(t, err)

	end, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "green", end.Verdict)
}

func TestFollowRetriesAnUnavailableServer(t *testing.T) {
	t.Parallel()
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
	follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey, Limits: patience.Limits{InitialBackoff: time.Millisecond}})
	require.NoError(t, err)

	var connections []connection

	end, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, recordConnections(&connections))

	require.NoError(t, err)
	require.Equal(t, "errored", end.Verdict)
	require.Equal(t, int32(2), attempts.Load())
	require.Equal(t, []connection{{offset: 0, attempt: 2}}, connections, "a refused handshake opened no connection, but counts as an attempt")
}

func TestFollowStopsWhenTheContextEnds(t *testing.T) {
	t.Parallel()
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

	_, err := newFollower(t, server).Follow(ctx, runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorIs(t, err, context.Canceled)
}

func TestFollowCopiesALogReplayedAsOneLargeFrame(t *testing.T) {
	t.Parallel()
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
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: 30 * time.Second, Limits: patience.Limits{MaximumAttempts: 1}})
	require.NoError(t, err)

	end, err := follower.Follow(t.Context(), runID, 0, counter, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, int64(logBytes), counter.written)
	require.Equal(t, "green", end.Verdict)
	require.Len(t, server.offsets(), 1)
}

func TestFollowStopsAtATextFrameThatIsNoJSON(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendText(t, connection, `{"type":"end",`)
		waitForClient(connection)
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorIs(t, err, follow.ErrProtocol)
	require.Len(t, server.offsets(), 1, "a protocol error is not retried")
}

func TestFollowStopsWhenTheLogCannotBeWritten(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendBinary(t, connection, "line\n")
		waitForClient(connection)
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, failingWriter{}, follow.Events{})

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
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		message := websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "offset beyond the log")
		_ = connection.WriteControl(websocket.CloseMessage, message, time.Now().Add(time.Second)) // the follower reports what arrived
		waitForClient(connection)
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 1<<20, &bytes.Buffer{}, follow.Events{})

	require.ErrorIs(t, err, follow.ErrRefused)
	require.ErrorContains(t, err, "offset beyond the log")
	require.Len(t, server.offsets(), 1, "a final no is not asked again")
}

func TestNewRefusesAnInvalidServer(t *testing.T) {
	t.Parallel()
	_, err := follow.New(&follow.Options{ServerURL: "ftp://example.com", APIKey: apiKey})
	require.ErrorContains(t, err, "not http or https")
	for _, unusable := range []string{"ftp://user:secret@example.com", "http://user:secret@example.com:abc"} {
		_, err = follow.New(&follow.Options{ServerURL: unusable, APIKey: apiKey})
		require.Error(t, err, unusable)
		require.NotContains(t, err.Error(), "secret", unusable)
	}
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

// livingBound is the least a test gives a connection that is to live, the client's idle timeout
// or a server's patience: a busy machine leaves a process without time for about a second, and a
// shorter bound takes that for silence.
const livingBound = time.Second

func newFollower(t *testing.T, server *logServer) *follow.Follower {
	t.Helper()
	follower, err := follow.New(&follow.Options{
		ServerURL:   server.server.URL,
		APIKey:      apiKey,
		IdleTimeout: livingBound, Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond, MaximumBackoff: 5 * time.Millisecond},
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

// deaf is a server gone silent: it reads on, to learn of the client's close, and answers nothing.
func deaf(connection *websocket.Conn) {
	connection.SetPingHandler(func(string) error { return nil })
	waitForClient(connection)
}

// answer keeps reading, which answers the client's pings, for that long; it answers whether the
// client is still there.
func answer(connection *websocket.Conn, atLeast time.Duration) bool {
	gone := make(chan struct{})
	go func() { waitForClient(connection); close(gone) }()
	select {
	case <-gone:
		return false
	case <-time.After(atLeast):
		return true
	}
}

// A server that says nothing and answers the follower's pings is alive, however long its run is
// quiet.
func TestFollowKeepsAServerThatAnswersItsPings(t *testing.T) {
	t.Parallel()
	const idleTimeout = livingBound
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		if answer(connection, 3*idleTimeout) {
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 0})
		}
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, []int64{0}, server.offsets(), "one connection")
}

// slowOutput takes long over its first write, as a stopped terminal or a full pipe does.
type slowOutput struct {
	bytes.Buffer
	takes time.Duration
}

func (w *slowOutput) Write(data []byte) (int, error) {
	time.Sleep(w.takes)
	w.takes = 0
	return w.Buffer.Write(data)
}

// The time the output takes is no silence of the server.
func TestFollowKeepsItsConnectionWhileTheOutputBlocks(t *testing.T) {
	t.Parallel()
	const idleTimeout = livingBound
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		if attempt > 0 {
			return // a second connection: the assertions below say so
		}
		sendBinary(t, connection, "one\n")
		if answer(connection, 4*idleTimeout) {
			sendBinary(t, connection, "two\n")
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 8})
		}
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)
	output := &slowOutput{takes: 2 * idleTimeout}

	_, err = follower.Follow(t.Context(), runID, 0, output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "one\ntwo\n", output.String())
	require.Equal(t, []int64{0}, server.offsets(), "one connection")
}

// A quiet run whose server dies again and again is followed to its end: a connection the server
// answered on for longer than the idle timeout was progress.
func TestFollowOutlivesAQuietRunsDeadConnections(t *testing.T) {
	t.Parallel()
	const idleTimeout = livingBound
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		if attempt == 3 {
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 0})
			return
		}
		dies := time.Now().Add(2 * idleTimeout)
		connection.SetPingHandler(func(data string) error {
			if time.Now().After(dies) {
				return nil // dead: nothing comes back
			}
			return connection.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
		})
		waitForClient(connection)
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 2, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Len(t, server.offsets(), 4)
}

// The end frame's timedOut is read from the wire by its name (B132).
func TestFollowReadsATimeoutFromTheEndFrame(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendText(t, connection, `{"type":"end","state":"finished","verdict":"red","timedOut":true,"offset":0}`)
	})

	end, err := newFollower(t, server).Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.True(t, end.TimedOut)
}

// swapped is a server replaced while its log is followed: the first connection drops after a
// line, then away requests get no answer (a proxy's 502, 503 and 504, or a closed connection),
// then the server serves the rest; away below zero never comes back.
func swapped(t *testing.T, away int, bound time.Duration) (*follow.Follower, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	upgrader := websocket.Upgrader{}
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		number := int(requests.Add(1))
		if number > 1 && (away < 0 || number <= 1+away) {
			if status := []int{0, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout}[number%4]; status != 0 {
				writer.WriteHeader(status)
				return
			}
			panic(http.ErrAbortHandler) // the connection closes without an answer
		}
		connection, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		if number == 1 {
			_ = connection.WriteMessage(websocket.BinaryMessage, []byte("one\n"))
			return
		}
		assert.Equal(t, "4", request.URL.Query().Get("offset"))
		_ = connection.WriteMessage(websocket.BinaryMessage, []byte("two\n"))
		sendText(t, connection, `{"type":"end","state":"finished","verdict":"green","offset":8}`)
		waitForClient(connection)
	}))
	t.Cleanup(testServer.Close)
	follower, err := follow.New(&follow.Options{
		ServerURL: testServer.URL, APIKey: apiKey, Limits: patience.Limits{MaximumAttempts: 3, Patience: bound, InitialBackoff: time.Millisecond, MaximumBackoff: 10 * time.Millisecond},
	})
	require.NoError(t, err)
	return follower, &requests
}

// heard records a follow's losses and returns.
type heard struct{ lost, back, connected int }

func (h *heard) events() follow.Events {
	return follow.Events{
		Connected: func(int64, int) { h.connected++ },
		Lost:      func(error, time.Duration) { h.lost++ },
		Back:      func(int64, int) { h.back++ },
	}
}

func TestFollowOutlivesAServerThatIsAway(t *testing.T) {
	t.Parallel()
	follower, requests := swapped(t, 12, time.Minute) // more than MaximumAttempts
	var log bytes.Buffer
	said := &heard{}

	end, err := follower.Follow(t.Context(), runID, 0, &log, said.events())

	require.NoError(t, err)
	require.Equal(t, "green", end.Verdict)
	require.Equal(t, "one\ntwo\n", log.String())
	require.Equal(t, int32(14), requests.Load())
	require.Equal(t, heard{lost: 1, back: 1, connected: 1}, *said, "once each, nothing per attempt")
}

func TestFollowGivesUpAServerThatNeverComesBack(t *testing.T) {
	t.Parallel()
	follower, _ := swapped(t, -1, 2*time.Second)
	said := &heard{}
	began := time.Now()

	_, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, said.events())

	require.ErrorContains(t, err, "no progress from the server for 2s at offset 4")
	require.GreaterOrEqual(t, time.Since(began), 2*time.Second)
	require.Equal(t, heard{lost: 1, connected: 1}, *said)
}

func TestFollowStopsWhileTheServerIsAway(t *testing.T) {
	t.Parallel()
	follower, _ := swapped(t, -1, time.Minute)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	_, err := follower.Follow(ctx, runID, 0, &bytes.Buffer{}, follow.Events{Lost: func(error, time.Duration) { cancel() }})

	require.ErrorIs(t, err, context.Canceled)
}

// flapping is a server that alternates between a stream it drops without a byte and a 502.
func flapping(t *testing.T, attempts int, bound time.Duration) *follow.Follower {
	t.Helper()
	var requests atomic.Int32
	upgrader := websocket.Upgrader{}
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if requests.Add(1)%2 == 0 {
			writer.WriteHeader(http.StatusBadGateway)
			return
		}
		connection, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		_ = connection.Close()
	}))
	t.Cleanup(testServer.Close)
	follower, err := follow.New(&follow.Options{
		ServerURL: testServer.URL, APIKey: apiKey, Limits: patience.Limits{MaximumAttempts: attempts, Patience: bound, InitialBackoff: time.Millisecond, MaximumBackoff: time.Minute},
	})
	require.NoError(t, err)
	return follower
}

func TestFollowCountsDropsAcrossAnUnansweredAttempt(t *testing.T) {
	t.Parallel()
	follower := flapping(t, 6, time.Minute)

	_, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "gave up after 6 attempts at offset 0")
}

func TestFollowEndsAMixtureOfFailuresAtThePatience(t *testing.T) {
	t.Parallel()
	follower := flapping(t, 1000, 300*time.Millisecond)

	_, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "no progress from the server for 300ms")
}

func TestFollowCountsAConnectionThatHeldAsProgress(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		if attempt < 4 {
			<-time.After(500 * time.Millisecond) // how long the server holds the stream before it drops it
			return
		}
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 0})
		waitForClient(connection)
	})
	follower, err := follow.New(&follow.Options{
		ServerURL: server.server.URL, APIKey: apiKey, Limits: patience.Limits{MaximumAttempts: 2, InitialBackoff: time.Millisecond, MaximumBackoff: 10 * time.Millisecond},
	})
	require.NoError(t, err)

	end, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "green", end.Verdict)
}

func TestFollowStopsAtOnceAtACertificateItDoesNotTrust(t *testing.T) {
	t.Parallel()
	testServer := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(testServer.Close)
	follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey})
	require.NoError(t, err)
	said := &heard{}

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, said.events())

	require.ErrorContains(t, err, "certificate")
	require.Equal(t, heard{}, *said)
}

// stalled is a server that reads the handshake and never answers it.
func stalled(t *testing.T) (*httptest.Server, chan struct{}) {
	t.Helper()
	asked := make(chan struct{}, 16)
	testServer := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		asked <- struct{}{}
		<-request.Context().Done()
	}))
	t.Cleanup(testServer.Close)
	return testServer, asked
}

func TestFollowStopsAtOnceWhenCancelledInAHandshake(t *testing.T) {
	t.Parallel()
	testServer, asked := stalled(t)
	follower, err := follow.New(&follow.Options{ServerURL: testServer.URL, APIKey: apiKey, HandshakeTimeout: time.Minute})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ended := make(chan error, 1)
	go func() {
		_, err := follower.Follow(ctx, runID, 0, &bytes.Buffer{}, follow.Events{})
		ended <- err
	}()
	<-asked

	cancel()

	select {
	case err := <-ended:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("the follow still waits for the handshake")
	}
}

func TestFollowCountsTheFirstUnansweredHandshakeInThePatience(t *testing.T) {
	t.Parallel()
	testServer, asked := stalled(t)
	follower, err := follow.New(&follow.Options{
		ServerURL: testServer.URL, APIKey: apiKey, HandshakeTimeout: 2 * time.Second,
		Limits: patience.Limits{Patience: time.Second},
	})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "no progress from the server for 1s")
	require.Len(t, asked, 1)
}

func TestFollowDoesNotCountAConnectionThatDelivered(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		switch attempt {
		case 0:
			sendBinary(t, connection, "one\n")
		case 3:
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 4})
			waitForClient(connection)
		}
	})
	follower, err := follow.New(&follow.Options{
		ServerURL: server.server.URL, APIKey: apiKey,
		Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond, MaximumBackoff: time.Second},
	})
	require.NoError(t, err)

	end, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "green", end.Verdict)
}

func TestFollowWaitsAsLongAsTheServerAsks(t *testing.T) {
	t.Parallel()
	var requests atomic.Int32
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		writer.Header().Set("Retry-After", "5")
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(testServer.Close)
	follower, err := follow.New(&follow.Options{
		ServerURL: testServer.URL, APIKey: apiKey,
		Limits: patience.Limits{Patience: 300 * time.Millisecond, InitialBackoff: time.Millisecond, MaximumBackoff: time.Millisecond},
	})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "no progress from the server for 300ms")
	require.ErrorContains(t, err, "bad handshake", "the server's answer, not the end of the time")
	require.Equal(t, int32(1), requests.Load(), "the one wait lasts to the end of the patience, not the backoff of 1 ms")
}

func TestFollowNamesTheLastFailureWhenTheTimeIsOver(t *testing.T) {
	t.Parallel()
	testServer := httptest.NewServer(http.NotFoundHandler())
	testServer.Close() // nothing listens there any more
	follower, err := follow.New(&follow.Options{
		ServerURL: testServer.URL, APIKey: apiKey,
		Limits: patience.Limits{Patience: 200 * time.Millisecond, InitialBackoff: 50 * time.Millisecond},
	})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "no progress from the server for 200ms")
	require.ErrorContains(t, err, "connection refused")
}

// afterUnavailable is a server that answers 503 once and then serves every stream.
func afterUnavailable(t *testing.T, serve func(connection *websocket.Conn)) string {
	t.Helper()
	var requests atomic.Int32
	upgrader := websocket.Upgrader{}
	testServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if requests.Add(1) == 1 {
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		connection, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		serve(connection)
	}))
	t.Cleanup(testServer.Close)
	return testServer.URL
}

func TestFollowBoundsAStreamThatStaysSilentByThePatience(t *testing.T) {
	t.Parallel()
	serverURL := afterUnavailable(t, func(connection *websocket.Conn) {
		connection.SetPingHandler(func(string) error { return nil }) // nothing comes back
		waitForClient(connection)
	})
	follower, err := follow.New(&follow.Options{
		ServerURL: serverURL, APIKey: apiKey, IdleTimeout: time.Minute,
		Limits: patience.Limits{Patience: 2 * time.Second, InitialBackoff: time.Millisecond},
	})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "no progress from the server for 2s")
}

func TestFollowKeepsAQuietStreamThatAnswers(t *testing.T) {
	t.Parallel()
	serverURL := afterUnavailable(t, func(connection *websocket.Conn) {
		gone := make(chan struct{})
		go func() { waitForClient(connection); close(gone) }() // reading answers the client's ping
		select {
		case <-gone:
		case <-time.After(5 * time.Second): // a quiet run, longer than the patience
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 0})
			<-gone
		}
	})
	follower, err := follow.New(&follow.Options{
		ServerURL: serverURL, APIKey: apiKey, IdleTimeout: time.Minute,
		Limits: patience.Limits{Patience: 4 * time.Second, InitialBackoff: time.Millisecond},
	})
	require.NoError(t, err)

	end, err := follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "green", end.Verdict)
}

func TestFollowDoesNotCountASilentEndAsProgressAfterAPing(t *testing.T) {
	t.Parallel()
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		<-time.After(20 * time.Millisecond) // longer than MaximumBackoff
		_ = connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second))
		deaf(connection)
	})
	follower, err := follow.New(&follow.Options{
		ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: livingBound,
		Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond, MaximumBackoff: 10 * time.Millisecond},
	})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.ErrorContains(t, err, "gave up after 3 attempts")
}

// The server gives up a client it has no pong from (B72: its read deadline is pushed out by pongs
// alone). While the output blocks, the follower reads no ping and answers none, so it sends pongs
// of its own.
func TestFollowKeepsTheServerWhileTheOutputBlocks(t *testing.T) {
	t.Parallel()
	const idleTimeout, serversPatience = livingBound, livingBound * 3 / 2
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		if attempt > 0 {
			return // a second connection: the assertions below say so
		}
		extend := func() { _ = connection.SetReadDeadline(time.Now().Add(serversPatience)) }
		extend()
		connection.SetPongHandler(func(string) error { extend(); return nil })
		gone := make(chan struct{})
		go func() { waitForClient(connection); close(gone) }()
		sendBinary(t, connection, "one\n")
		ticker := time.NewTicker(serversPatience / 3) // the server's pings, answered while the follower reads
		defer ticker.Stop()
		for end := time.After(3 * serversPatience); ; {
			select {
			case <-gone:
				return
			case <-ticker.C:
				_ = connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)) // a failed one shows in gone
			case <-end:
				sendBinary(t, connection, "two\n")
				sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 8})
				return
			}
		}
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)
	output := &slowOutput{takes: 2 * serversPatience}

	_, err = follower.Follow(t.Context(), runID, 0, output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "one\ntwo\n", output.String())
	require.Equal(t, []int64{0}, server.offsets(), "one connection")
}

// The line of a log that began anew is output as any other: the time it takes is no silence of
// the server.
func TestFollowKeepsItsConnectionWhileTheTakenBackLineBlocks(t *testing.T) {
	t.Parallel()
	const idleTimeout = livingBound // the line still blocks past five of them
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		if attempt > 0 {
			return
		}
		sendText(t, connection, `{"type":"opened","attempt":1,"generation":2,"restarted":true}`)
		if answer(connection, 8*idleTimeout) {
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 0})
		}
	})
	follower, err := follow.New(&follow.Options{
		ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout,
		Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond},
	})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &slowOutput{takes: 6 * idleTimeout}, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, []int64{0}, server.offsets(), "one connection")
}

// A server that answered a ping and then falls silent after a part of the log: it is asked a third
// of the idle timeout after its last sign of life, given up one idle timeout after it, and the
// log goes on at the offset reached.
func TestFollowResumesASilencedServerInTime(t *testing.T) {
	t.Parallel()
	const idleTimeout = 3 * time.Second
	var ponged, asked atomic.Int64
	redialed := make(chan time.Time, 1)
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		if attempt > 0 {
			redialed <- time.Now()
			sendBinary(t, connection, "def")
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 6})
			return
		}
		connection.SetPingHandler(func(data string) error {
			if ponged.Load() != 0 {
				asked.CompareAndSwap(0, time.Now().UnixNano())
				return nil // silent from here on
			}
			ponged.Store(time.Now().UnixNano())
			return connection.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
		})
		sendBinary(t, connection, "abc")
		waitForClient(connection)
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)
	var output bytes.Buffer

	_, err = follower.Follow(t.Context(), runID, 0, &output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "abcdef", output.String())
	require.Equal(t, []int64{0, 3}, server.offsets())
	lastSign := time.Unix(0, ponged.Load())
	require.InDelta(t, idleTimeout/3, time.Unix(0, asked.Load()).Sub(lastSign), float64(idleTimeout/10), "the ping")
	require.InDelta(t, idleTimeout, (<-redialed).Sub(lastSign), float64(idleTimeout/5), "the redial")
}

// firstWritesSlow takes long over each of its first writes, as a slow pipe does.
type firstWritesSlow struct {
	bytes.Buffer
	writes int
	takes  time.Duration
	// through, where set, is closed when the last slow write returns.
	through chan struct{}
}

func (w *firstWritesSlow) Write(data []byte) (int, error) {
	if w.writes > 0 {
		w.writes--
		time.Sleep(w.takes)
		if w.writes == 0 && w.through != nil {
			close(w.through)
		}
	}
	return w.Buffer.Write(data)
}

// Writes one after the other, each too short to count as a block of its own, hold the reading as
// long as one long write does: the pongs go on across them.
func TestFollowKeepsTheServerWhileManyShortWritesBlock(t *testing.T) {
	t.Parallel()
	const idleTimeout, serversPatience, writes = livingBound, livingBound * 4 / 3, 10
	payload := bytes.Repeat([]byte("x"), 1<<20) // one frame, so many writes with no frame read between them
	through := make(chan struct{})
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		if attempt > 0 {
			return // a second connection: the assertions below say so
		}
		extend := func() { _ = connection.SetReadDeadline(time.Now().Add(serversPatience)) }
		extend()
		connection.SetPongHandler(func(string) error { extend(); return nil })
		gone := make(chan struct{})
		go func() { waitForClient(connection); close(gone) }()
		sendBinary(t, connection, string(payload))
		// The end waits for the slow writes: a payload the kernel already holds says nothing of
		// whether the follower kept the connection while it could not read.
		select {
		case <-gone:
		case <-through:
		}
		select {
		case <-gone:
			return
		default:
		}
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: int64(len(payload))})
		<-gone // read the follower's last pongs: a close with them unread resets the connection
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 3, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)
	output := &firstWritesSlow{writes: writes, takes: 200 * time.Millisecond, through: through} // shorter than a third of it, together longer than the server waits

	_, err = follower.Follow(t.Context(), runID, 0, output, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, len(payload), output.Len())
	require.Equal(t, []int64{0}, server.offsets(), "one connection")
}

// That the way passes pings is remembered for the whole follow: a connection that is silent from
// its start, after one that was answered, is given up at the idle timeout, not five times later.
func TestFollowRemembersAPongAcrossConnections(t *testing.T) {
	t.Parallel()
	const idleTimeout = livingBound
	var silentSince atomic.Int64
	redialed := make(chan time.Time, 1)
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, attempt int) {
		switch attempt {
		case 0:
			answer(connection, idleTimeout) // a ping of this one is answered, then it drops
		case 1:
			silentSince.Store(time.Now().UnixNano())
			deaf(connection)
		default:
			redialed <- time.Now()
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 0})
		}
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 4, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Less(t, (<-redialed).Sub(time.Unix(0, silentSince.Load())), 3*idleTimeout, "not the 5 times of a way that passes no pongs")
}

// A log that writes without a pause of a third of the idle timeout is never quiet enough to be
// asked, so each connection is asked that long after it opened all the same: the pong binds it to
// the idle timeout although none of this follow was answered before (the first drops unread). Once
// its server falls silent it is given up after that, not five times later.
func TestFollowBindsABusyConnectionToTheIdleTimeout(t *testing.T) {
	t.Parallel()
	for name, lost := range map[string]int64{"the first pong arrives": 0, "the first pong is lost": 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			followBusyThenSilent(t, lost)
		})
	}
}

// followBusyThenSilent follows a log that is busy for two idle timeouts and then silent, from a
// server that answers no ping of the first lost ones.
func followBusyThenSilent(t *testing.T, lost int64) {
	const idleTimeout = time.Second
	var pings, pingsWhileBusy atomic.Int64
	var silentSince atomic.Int64
	redialed := make(chan time.Time, 1)
	server := newLogServer(t, func(connection *websocket.Conn, offset int64, attempt int) {
		switch attempt {
		case 0:
			_ = connection.UnderlyingConn().Close()
		case 1:
			var silent atomic.Bool
			connection.SetPingHandler(func(data string) error {
				if pings.Add(1) <= lost || silent.Load() {
					return nil
				}
				return connection.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
			})
			gone := make(chan struct{})
			go func() { waitForClient(connection); close(gone) }()
			for range 20 {
				sendBinary(t, connection, "x")
				time.Sleep(idleTimeout / 10)
			}
			pingsWhileBusy.Store(pings.Load())
			silent.Store(true)
			silentSince.Store(time.Now().UnixNano())
			<-gone
		default:
			redialed <- time.Now()
			sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: offset})
		}
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout, Limits: patience.Limits{MaximumAttempts: 4, InitialBackoff: time.Millisecond}})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.LessOrEqual(t, pingsWhileBusy.Load(), lost+2, "once a pong is seen, data puts the next ping off")
	require.Less(t, (<-redialed).Sub(time.Unix(0, silentSince.Load())), 2*idleTimeout, "not the 5 times of a way that passes no pongs")
}

// On a way that passes no pongs a busy log is asked again and again, a third of the idle timeout
// apart and not at every frame.
func TestFollowAsksAgainEveryThirdWhileNoPingIsAnswered(t *testing.T) {
	t.Parallel()
	const idleTimeout = time.Second
	asked := make(chan int64, 1)
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		var pings atomic.Int64
		connection.SetPingHandler(func(string) error { pings.Add(1); return nil })
		gone := make(chan struct{})
		go func() { waitForClient(connection); close(gone) }()
		for range 20 {
			sendBinary(t, connection, "x")
			time.Sleep(idleTimeout / 10)
		}
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 20})
		<-gone
		asked <- pings.Load()
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, IdleTimeout: idleTimeout})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	pings := <-asked
	require.GreaterOrEqual(t, pings, int64(2), "asked once only")
	require.LessOrEqual(t, pings, int64(9), "asked at every frame")
}

// A server done with a short log closes without reading on, and what reaches it then resets the
// connection, what the reader has yet to take with it: a connection that young is not pinged.
func TestFollowDoesNotPingAConnectionAsItOpens(t *testing.T) {
	t.Parallel()
	read := make(chan int, 1)
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		pings := 0
		connection.SetPingHandler(func(string) error { pings++; return nil })
		sendBinary(t, connection, "x")
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0), Offset: 1})
		waitForClient(connection) // whatever the follower sent before its close is read by now
		read <- pings
	})

	_, err := newFollower(t, server).Follow(t.Context(), runID, 0, &bytes.Buffer{}, follow.Events{})

	require.NoError(t, err)
	require.Zero(t, <-read)
}

// The handshake of a log says the release of the CLI, as its other requests do.
func TestFollowNamesItsReleaseInTheHandshake(t *testing.T) {
	t.Parallel()
	agents := make(chan string, 1)
	server := newLogServer(t, func(connection *websocket.Conn, _ int64, _ int) {
		sendEnd(t, connection, follow.End{State: "finished", Verdict: "green", ExitCode: new(0)})
		waitForClient(connection)
	})
	logs := server.server.Config.Handler
	server.server.Config.Handler = http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		agents <- request.UserAgent()
		logs.ServeHTTP(writer, request)
	})
	follower, err := follow.New(&follow.Options{ServerURL: server.server.URL, APIKey: apiKey, UserAgent: "builder/v1.2.3"})
	require.NoError(t, err)

	_, err = follower.Follow(t.Context(), runID, 0, io.Discard, follow.Events{})

	require.NoError(t, err)
	require.Equal(t, "builder/v1.2.3", <-agents)
}
