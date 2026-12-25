package socket_test

import (
	"cmp"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/pkg/apiclient"
)

// The socket is tested against the real server of a test application wherever its hub suffices,
// and against a frame-level server only for what the real one cannot do: stall.

var postgres = testdatabase.NewServer()

func TestMain(m *testing.M) {
	gin.SetMode(gin.ReleaseMode)
	goleak.VerifyTestMain(postgres.Main(m))
}

// quick is a rhythm short enough for the tests. A dial's deadline is past what a busy host stands
// still; a test of that deadline shortens it.
var quick = socket.Rhythm{
	PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, WelcomeTimeout: 5 * time.Second,
	BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond, HoldingCap: 100 * time.Millisecond, FenceAfter: time.Hour,
}

// agentSide is an agent's socket and what it was told.
type agentSide struct {
	socket   *socket.Socket
	registry *prometheus.Registry
	welcomes chan protocol.Welcome
	fences   atomic.Int32
	holding  atomic.Bool
	// connectedAtWelcome is whether the socket delivered when it was told a welcome.
	connectedAtWelcome atomic.Bool
	stop               func()
	// events are the fields of every wide event the socket emitted.
	eventsMutex sync.Mutex
	events      []map[string]any
}

// connectionEvents answers the fields of the socket's agent.connection events.
func (s *agentSide) connectionEvents() []map[string]any {
	s.eventsMutex.Lock()
	defer s.eventsMutex.Unlock()
	var found []map[string]any
	for _, fields := range s.events {
		if fields["name"] == "agent.connection" {
			found = append(found, fields)
		}
	}
	return found
}

// run runs a socket to serverURL with key and rhythm until the test ends or stop.
func run(t *testing.T, serverURL, key string, rhythm socket.Rhythm, adjust ...func(options *socket.Options)) *agentSide {
	t.Helper()
	return runWithin(t, t.Context(), serverURL, key, rhythm, adjust...)
}

// runWithin is run with the socket's context made from parent, for its values.
//
//nolint:revive // run's arguments and the context
func runWithin(t *testing.T, parent context.Context, serverURL, key string, rhythm socket.Rhythm, adjust ...func(options *socket.Options)) *agentSide {
	t.Helper()
	side := &agentSide{registry: prometheus.NewRegistry(), welcomes: make(chan protocol.Welcome, 32)}
	hello := testapplication.NewHello()
	var created *socket.Socket
	options := &socket.Options{
		ServerURL: serverURL, Key: key, Hello: func() protocol.Hello { return hello },
		Welcomed: func(welcome protocol.Welcome) {
			if created.Connected() {
				side.connectedAtWelcome.Store(true)
			}
			side.welcomes <- welcome
		},
		Frame: func(frameType string, data []byte) error {
			if frameType != protocol.TypeAssign {
				return nil
			}
			var assign protocol.Assign
			return protocol.Decode(data, &assign)
		},
		Holding: side.holding.Load, Fence: func() { side.fences.Add(1) },
		Emitter: wideevent.EmitterFunc(func(we *wideevent.Event) {
			side.eventsMutex.Lock()
			defer side.eventsMutex.Unlock()
			side.events = append(side.events, we.FieldsMap())
		}), Registerer: side.registry, Namespace: "builder", Rhythm: rhythm,
	}
	for _, change := range adjust {
		change(options)
	}
	created, err := socket.New(options)
	require.NoError(t, err)
	side.socket = created
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	ended := make(chan error, 1)
	go func() { ended <- created.Run(ctx) }()
	side.stop = sync.OnceFunc(func() {
		cancel()
		if err := <-ended; err != nil { // nil: a Stop ended it, and it dialled no more
			require.ErrorIs(t, err, context.Canceled)
		}
	})
	t.Cleanup(side.stop)
	return side
}

// agentApplication is a test application with a quick rhythm on the server's side of the socket.
func agentApplication(t *testing.T) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, AgentRhythm: controller.AgentRhythm{HelloTimeout: 2 * time.Second, IdleTimeout: 2 * time.Second, PingInterval: 200 * time.Millisecond},
	})
}

func (s *agentSide) reconnects() float64 {
	families, err := s.registry.Gather()
	if err != nil {
		return -1
	}
	for _, family := range families {
		if family.GetName() == "builder_agent_socket_reconnects_total" {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}
	return -1
}

// The agent dials with its key and the version's subprotocol, says hello and is welcomed with a
// generation; the connection then delivers its frames (B82).
func TestTheAgentIsWelcomedWithAGeneration(t *testing.T) {
	t.Parallel()
	// silences longer than a busy host stands still, on both sides
	const silence = 5 * time.Second
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		Idle: true, AgentRhythm: controller.AgentRhythm{HelloTimeout: silence, IdleTimeout: silence, PingInterval: 200 * time.Millisecond},
	})
	_, key := application.IssueAgentKey(t, "agent-1")
	rhythm := quick
	rhythm.IdleTimeout, rhythm.WelcomeTimeout = silence, silence
	side := run(t, application.Server.URL, key, rhythm)
	welcome := <-side.welcomes
	require.Positive(t, welcome.Generation)
	require.Equal(t, int(testapplication.AgentGrace/time.Second), welcome.GraceSeconds)
	require.Eventually(t, side.socket.Connected, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, side.socket.Send(welcome.Generation, protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: 2, Free: 2, Occupied: nil}))
	require.ErrorIs(t, side.socket.Send(welcome.Generation-1, protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: 2, Free: 2}),
		socket.ErrOtherGeneration, "a frame of an older generation never goes out")
	logBytes := protocol.EncodeLog(protocol.LogBytes{Assignment: uuid.New(), Fence: 1, Data: []byte("x")})
	require.ErrorIs(t, side.socket.SendBinary(welcome.Generation-1, logBytes), socket.ErrOtherGeneration,
		"a binary frame of an older generation never goes out either")
	time.Sleep(3 * silence) // pings keep it: neither side ends an answered connection
	require.True(t, side.socket.Connected())
	require.Len(t, side.welcomes, 0, "one connection all along")
}

// A newer connection of the agent's key replaces the agent's with 4000; the agent dials again and
// is welcomed with a later generation (B82).
func TestAReplacedConnectionIsDialledAgainWithALaterGeneration(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	side := run(t, application.Server.URL, key, quick)
	first := <-side.welcomes
	intruder := application.DialAgent(t, testapplication.AgentDial{Key: key})
	intruder.Hello(testapplication.NewHello())
	second := <-side.welcomes
	require.Greater(t, second.Generation, first.Generation)
	require.Eventually(t, side.socket.Connected, 5*time.Second, 10*time.Millisecond)
	require.ErrorIs(t, side.socket.Send(first.Generation, protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: 2, Free: 2}),
		socket.ErrOtherGeneration, "the replaced connection's frames never reach the new one")
	require.Positive(t, side.reconnects())
	require.Equal(t, protocol.CloseReplaced, intruder.AwaitClose(), "the agent's new connection replaced the intruder's in turn")
}

// A revoked key's dials are refused with 4401: the agent keeps dialling with backoff, never in a
// tight loop (B82).
func TestARefusedAgentDialsWithBackoff(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	_, err := application.Client(t, testapplication.AdminKey).RevokeKey(t.Context(), apiclient.RevokeKeyParameters{ID: keyID}, nil)
	require.NoError(t, err)
	side := run(t, application.Server.URL, key, quick)
	time.Sleep(2 * time.Second)
	dials := side.reconnects() + 1
	require.GreaterOrEqual(t, dials, 3.0, "it keeps dialling")
	require.LessOrEqual(t, dials, 15.0, "with backoff: at most one dial per 0.4 s once it grew, not a tight loop")
	require.False(t, side.socket.Connected())
	require.ErrorIs(t, side.socket.Send(1, protocol.CapacityReport{Type: protocol.TypeCapacity}), socket.ErrNotConnected)
}

// stallingServer upgrades every dial and then says nothing: no welcome, no ping.
func stallingServer(t *testing.T, dials *atomic.Int32) *httptest.Server {
	t.Helper()
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		dials.Add(1)
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// A server that stalls before its welcome has each dial abandoned after the welcome's bound and
// the next one started at once (B82); with no frame from a leader for the self-fence's bound the
// agent fences once, and again only after a frame came since (B85).
func TestAStallingServerIsDialledAgainAndTheAgentFences(t *testing.T) {
	t.Parallel()
	var dials atomic.Int32
	server := stallingServer(t, &dials)
	rhythm := quick
	rhythm.FenceAfter, rhythm.WelcomeTimeout = 1500*time.Millisecond, 500*time.Millisecond
	side := run(t, server.URL, "bld_key", rhythm)
	require.Eventually(t, func() bool { return dials.Load() >= 3 }, 8*time.Second, 10*time.Millisecond,
		"each dial abandoned after 0.5 s, the next at once")
	require.Eventually(t, func() bool { return side.fences.Load() == 1 }, 5*time.Second, 10*time.Millisecond, "fenced")
	time.Sleep(2 * rhythm.FenceAfter)
	require.Equal(t, int32(1), side.fences.Load(), "once per silence")
}

// The self-fence's clock runs on every frame from the leader, its pings among them: an agent
// connected to a leader never fences (B85).
func TestAConnectedAgentNeverFences(t *testing.T) {
	t.Parallel()
	application := agentApplication(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	rhythm := quick
	// A frame comes every 200 ms; the bound is far above what a loaded host delays one by, and the
	// wait is past it, so a clock the frames did not reset would have fired.
	rhythm.FenceAfter = 5 * time.Second
	side := run(t, application.Server.URL, key, rhythm)
	<-side.welcomes
	time.Sleep(rhythm.FenceAfter + time.Second)
	require.Zero(t, side.fences.Load(), "the server's pings and pongs keep the clock")
}

// While the agent holds a running run it dials at least every HoldingCap, whatever its backoff
// grew to (B82: a leader back within B85's bound finds it in time).
func TestAnAgentHoldingARunDialsAtLeastEverySecond(t *testing.T) {
	t.Parallel()
	refused := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(refused.Close)
	rhythm := quick
	rhythm.BackoffCap = 10 * time.Second
	idle := run(t, refused.URL, "bld_key", rhythm)
	holding := run(t, refused.URL, "bld_key", rhythm)
	holding.holding.Store(true)
	// both wait on this host's timers, so the one's count is the measure of the other's
	require.Eventually(t, func() bool { return holding.reconnects() >= 12 }, testapplication.AwaitDeadline, 10*time.Millisecond,
		"about every 0.1 s while it holds a run")
	require.LessOrEqual(t, idle.reconnects(), 7.0, "the backoff doubles without one")
	require.Equal(t, 1, testutil.CollectAndCount(holding.registry, "builder_agent_socket_reconnects_total"))
}

// A malformed welcome closes the connection with 1007 (B82), and the agent dials again.
func TestAMalformedWelcomeClosesWith1007(t *testing.T) {
	t.Parallel()
	codes := make(chan int, 8)
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		if _, _, err := conn.ReadMessage(); err != nil { // the hello
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":`))
		_, _, err = conn.ReadMessage()
		var closed *websocket.CloseError
		if errors.As(err, &closed) {
			codes <- closed.Code
		}
	}))
	t.Cleanup(server.Close)
	run(t, server.URL, "bld_key", quick)
	require.Equal(t, websocket.CloseInvalidFramePayloadData, <-codes)
	require.Equal(t, websocket.CloseInvalidFramePayloadData, <-codes, "dialled again")
}

// frameServer is a frame-level agents' socket for the faults the real server cannot produce: it
// notes each dial's time and, after the upgrade and the hello, does what behave says; it answers
// no ping unless behave does.
type frameServer struct {
	server *httptest.Server
	mutex  sync.Mutex
	dials  []time.Time
	codes  chan int // the close codes the agent sent
}

func newFrameServer(t *testing.T, behave func(conn *websocket.Conn)) *frameServer {
	t.Helper()
	fake := &frameServer{codes: make(chan int, 64)}
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	fake.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		fake.mutex.Lock()
		fake.dials = append(fake.dials, time.Now())
		fake.mutex.Unlock()
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		conn.SetPingHandler(func(string) error { return nil }) // silent: no pong
		if _, _, err := conn.ReadMessage(); err != nil {       // the hello
			return
		}
		behave(conn)
		for {
			_, _, err := conn.ReadMessage()
			var closed *websocket.CloseError
			if errors.As(err, &closed) {
				fake.codes <- closed.Code
			}
			if err != nil {
				return
			}
		}
	}))
	t.Cleanup(fake.server.Close)
	return fake
}

// largestGap is the largest time between two dials' starts.
func (f *frameServer) largestGap() (time.Duration, int) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	var largest time.Duration
	for index := 1; index < len(f.dials); index++ {
		largest = max(largest, f.dials[index].Sub(f.dials[index-1]))
	}
	return largest, len(f.dials)
}

func welcome(conn *websocket.Conn) {
	_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 75})
}

func closeWith(code int) func(conn *websocket.Conn) {
	return func(conn *websocket.Conn) {
		_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
	}
}

// A server that accepts the connection but never answers the upgrade holds a dial no longer than
// the dial's one deadline, the welcome's 2 s from its start (B82); the next starts at once, and a
// stop ends a dial in the handshake at once.
func TestAStalledHandshakeIsAbandonedWithinTheDialsDeadline(t *testing.T) {
	t.Parallel()
	listener, accepted, _ := silentServer(t)
	short := quick
	short.WelcomeTimeout = 500 * time.Millisecond
	side := run(t, "http://"+listener, "bld_key", short)
	// The shortest gap between two dials is one a busy host did not stretch.
	last := testapplication.Receive(t, accepted, testapplication.AwaitDeadline, "the first dial")
	shortest := time.Hour
	for range 8 {
		next := testapplication.Receive(t, accepted, testapplication.AwaitDeadline, "the next dial")
		shortest, last = min(shortest, next.Sub(last)), next
	}
	require.Less(t, shortest, 1500*time.Millisecond, "each dial abandoned at 0.5 s, the next at once")
	side.stop()

	// a dial's deadline of an hour: only the stop can end it
	listener, accepted, hangUp := silentServer(t)
	patient := quick
	patient.WelcomeTimeout = time.Hour
	waiting := run(t, "http://"+listener, "bld_key", patient)
	t.Cleanup(hangUp) // before the socket's stop: one that does not end the dial fails, not hangs
	testapplication.Receive(t, accepted, testapplication.AwaitDeadline, "the dial")
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		waiting.stop()
	}()
	testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "a stop ends the handshake at once")
}

// silentServer accepts connections, holds them open and says nothing until hangUp or the test's
// end; accepted gets the time of each.
func silentServer(t *testing.T) (address string, accepted <-chan time.Time, hangUp func()) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	times := make(chan time.Time, 1024)
	var held []net.Conn
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			held = append(held, connection)
			select {
			case times <- time.Now():
			default:
			}
		}
	}()
	hangUp = sync.OnceFunc(func() {
		require.NoError(t, listener.Close())
		<-ended
		for _, connection := range held {
			_ = connection.Close()
		}
	})
	t.Cleanup(hangUp)
	return listener.Addr().String(), times, hangUp
}

// A welcomed connection that then carries no frame for the idle bound is ended by the agent, which
// dials again; at its stop the agent closes with 1001 (B82, RT-005).
func TestASilentConnectionIsEndedAndTheStopClosesWith1001(t *testing.T) {
	t.Parallel()
	fake := newFrameServer(t, welcome)
	side := run(t, fake.server.URL, "bld_key", quick)
	<-side.welcomes
	<-side.welcomes // the first connection ended after 1 s of silence, the second was welcomed
	require.False(t, side.connectedAtWelcome.Load(), "told the welcome before it delivers")
	side.stop()
	require.Eventually(t, func() bool {
		for {
			select {
			case code := <-fake.codes:
				if code == websocket.CloseGoingAway {
					return true
				}
			default:
				return false
			}
		}
	}, 5*time.Second, 10*time.Millisecond, "1001 at the stop")
}

// A dial refused with a close code after the upgrade is a loss like any other: a standby's 4503
// is dialled again at least every HoldingCap while the agent holds a run; a refused key's 4401
// waits for an admin and backs off to the cap whatever the agent holds (B82).
func TestRefusalsAfterTheUpgradeBackOffAsTheirCodeSays(t *testing.T) {
	t.Parallel()
	rhythm := quick
	rhythm.BackoffCap = 2 * time.Second
	// The waits the socket chose, in the dials' order, and no time measured: each is handed over
	// before the next dial, so every wait but the first was chosen with the agent holding.
	waits := func(code int) []time.Duration {
		server := newFrameServer(t, closeWith(code))
		chosen := make(chan time.Duration)
		side := run(t, server.server.URL, "bld_key", rhythm, func(options *socket.Options) {
			options.Wait = func(ctx context.Context, wait time.Duration) error {
				select {
				case chosen <- wait:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		})
		side.holding.Store(true)
		received := make([]time.Duration, 8)
		for index := range received {
			received[index] = <-chosen
		}
		side.stop()
		return received[1:]
	}

	for _, wait := range waits(protocol.CloseNotLeader) {
		require.LessOrEqual(t, wait, rhythm.HoldingCap, "the holding cap while holding, not the backoff")
	}
	revoked := waits(protocol.CloseUnauthorized)
	require.Greater(t, slices.Max(revoked), 500*time.Millisecond, "a refused key backs off past the holding cap")
	require.LessOrEqual(t, slices.Max(revoked), rhythm.BackoffCap, "never past the cap, jitter included")
}

// A leader of another protocol version is refused with 4409 before the hello, both ways, and dialled
// again at the backoff; the refusal is said once a minute (B130).
func TestALeaderOfAnotherVersionIsRefusedWith4409(t *testing.T) {
	t.Parallel()
	frames := make(chan string, 8)
	upgrader := websocket.Upgrader{Subprotocols: []string{"builder-agent.1"}}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, data, err := conn.ReadMessage()
		var closed *websocket.CloseError
		if errors.As(err, &closed) {
			frames <- strconv.Itoa(closed.Code)
			return
		}
		frames <- string(data)
	}))
	t.Cleanup(server.Close)
	side := run(t, server.URL, "bld_key", quick)
	require.Equal(t, strconv.Itoa(protocol.CloseVersion), <-frames, "closed with 4409, no hello")
	require.Equal(t, strconv.Itoa(protocol.CloseVersion), <-frames, "and dials again: a server's upgrade heals it")
	require.False(t, side.socket.Connected())
	require.Len(t, side.connectionEvents(), 1, "said once a minute, not at every dial")
}

// A server that executes the runs itself refuses with 4410: the agent dials again at its backoff,
// past the holding cap, and says it once a minute (W8g).
func TestAServerThatExecutesItselfIsDialledAtTheBackoffAndSaidOnceAMinute(t *testing.T) {
	t.Parallel()
	rhythm := quick
	rhythm.BackoffCap = time.Second
	// Only the refusal is under test: a dial a loaded host does not welcome in time is another
	// event, and one more line.
	rhythm.WelcomeTimeout = testapplication.AwaitDeadline
	executes := newFrameServer(t, closeWith(protocol.CloseServerExecutes))
	waits, record := chosenWaits()
	side := run(t, executes.server.URL, "bld_key", rhythm, record, func(options *socket.Options) {
		options.Holding = func() bool { return true }
	})

	var wait time.Duration
	for range 6 {
		wait = testapplication.Receive(t, waits, testapplication.AwaitDeadline, "a wait between dials")
	}

	require.GreaterOrEqual(t, wait, rhythm.BackoffCap, "past the holding cap")
	require.Len(t, side.connectionEvents(), 1, "said once a minute, not at every dial")
}

// Only a refusal for another version is said once a minute: every other ended connection, a refused
// key's among them, is said at each dial (B82, B130).
func TestARefusedKeyIsSaidAtEveryDial(t *testing.T) {
	t.Parallel()
	revoked := newFrameServer(t, closeWith(protocol.CloseUnauthorized))
	side := run(t, revoked.server.URL, "bld_key", quick)
	require.Eventually(t, func() bool { return len(side.connectionEvents()) >= 3 }, 5*time.Second, 10*time.Millisecond,
		"each refused dial on its event")
}

// Two agents on one key replace each other: a connection that ends with 4000 does not reset the
// backoff, so the conflict settles at the cap instead of a replacement at once (B82).
func TestAReplacedConnectionKeepsItsBackoff(t *testing.T) {
	t.Parallel()
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		welcome(conn)
		closeWith(protocol.CloseReplaced)(conn)
	})
	run(t, fake.server.URL, "bld_key", quick)
	time.Sleep(2 * time.Second)
	_, dials := fake.largestGap()
	require.LessOrEqual(t, dials, 9, "waits of 0.05, 0.1, 0.2, then 0.4 s: no replacement at once")
}

// A known frame whose fields break its rules closes the connection with 1007 (B82).
func TestAMalformedKnownFrameClosesWith1007(t *testing.T) {
	t.Parallel()
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		welcome(conn)
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"assign","assignment":"not a uuid"}`))
	})
	run(t, fake.server.URL, "bld_key", quick)
	require.Equal(t, websocket.CloseInvalidFramePayloadData, <-fake.codes)
}

// Pings before the welcome do not feed the self-fence's clock (the server has not shown that it
// leads, B85), and do not extend the dial's deadline.
func TestPingsBeforeTheWelcomeDoNotFeedTheFence(t *testing.T) {
	t.Parallel()
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		for range 40 { // pings, no welcome
			if conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)) != nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	})
	rhythm := quick
	rhythm.WelcomeTimeout = 2 * time.Second
	rhythm.FenceAfter = 600 * time.Millisecond
	side := run(t, fake.server.URL, "bld_key", rhythm)
	require.Eventually(t, func() bool { return side.fences.Load() == 1 }, 2*time.Second, 10*time.Millisecond,
		"fenced while a server that never welcomed it pings")
	_, dials := fake.largestGap()
	require.Equal(t, 1, dials, "within the dial's 2 s")
}

// A stop right after the connection's accept ends the dial at once, its handshake included.
func TestAStopEndsAHandshakeAtOnce(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })
	rhythm := quick
	rhythm.WelcomeTimeout = 5 * time.Second
	side := run(t, "http://"+listener.Addr().String(), "bld_key", rhythm)
	conn := <-accepted
	defer func() { _ = conn.Close() }()
	stopping := time.Now()
	side.stop()
	require.Less(t, time.Since(stopping), 300*time.Millisecond, "not the dial's 5 s")
}

// A connection another of the key replaced (4000) backs off past the holding cap even while the
// agent holds a run: two holding agents on one key do not swap every second (B82).
func TestAReplacedConnectionBacksOffPastTheHoldingCap(t *testing.T) {
	t.Parallel()
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		welcome(conn)
		closeWith(protocol.CloseReplaced)(conn)
	})
	waits := make(chan time.Duration)
	run(t, fake.server.URL, "bld_key", quick, func(options *socket.Options) {
		options.Holding = func() bool { return true }
		options.Wait = func(ctx context.Context, wait time.Duration) error {
			select {
			case waits <- wait:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})

	var waited []time.Duration
	for range 4 { // 50 ms, doubled three times
		waited = append(waited, <-waits)
	}

	require.Equal(t, quick.BackoffCap, waited[3], "past the 0.1 s holding cap, after %v", waited)
}

// A greeting the agent rejects shows no leader: malformed welcomes, dial after dial, do not hold
// off the self-fence (B85).
func TestARejectedGreetingDoesNotFeedTheFence(t *testing.T) {
	t.Parallel()
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"welcome"}`)) // generation 0: malformed
	})
	rhythm := quick
	rhythm.FenceAfter = 600 * time.Millisecond
	side := run(t, fake.server.URL, "bld_key", rhythm)
	require.Eventually(t, func() bool { return side.fences.Load() == 1 }, 3*time.Second, 10*time.Millisecond,
		"fenced while every greeting was rejected")
	_, dials := fake.largestGap()
	require.GreaterOrEqual(t, dials, 2)
}

// Greeted closes once the first hello went out, not before: the agent's gate for its cleanup
// (B86).
func TestGreetedClosesWithTheFirstHello(t *testing.T) {
	t.Parallel()
	refused := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(refused.Close)
	never := run(t, refused.URL, "bld_key", quick)
	fake := newFrameServer(t, welcome)
	greeted := run(t, fake.server.URL, "bld_key", quick)
	select {
	case <-greeted.socket.Greeted():
	case <-time.After(5 * time.Second):
		require.FailNow(t, "no gate after a hello")
	}
	select {
	case <-never.socket.Greeted():
		require.FailNow(t, "a gate without a hello")
	case <-time.After(300 * time.Millisecond):
	}
}

// A leader that is slow to read when the agent stops: its kernel still holds the run's last log
// frames. The agent's stop closes with 1001 and then waits for the leader's close before it ends
// the connection, reading on (a ping the leader sends after the agent's close included): closing at
// once would reset the connection, and on Linux a reset throws away what the leader has not read
// (B86, B89). The leader answers once it read every frame, and only then does the agent end.
func TestTheStopWaitsForTheLeadersCloseBeforeItEndsTheConnection(t *testing.T) {
	t.Parallel()
	const frames, frameBytes = 8, 32 << 10
	reading, closed, answer := make(chan struct{}), make(chan int, 1), make(chan struct{})
	pingNow, pinged := make(chan struct{}), make(chan struct{})
	var received atomic.Int64
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	leader := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		conn.SetPingHandler(func(string) error { return nil })
		conn.SetCloseHandler(func(code int, _ string) error {
			closed <- code
			<-answer
			_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)) // the leader's timer, after the agent's close
			return conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
		})
		if _, _, err := conn.ReadMessage(); err != nil { // the hello
			return
		}
		welcome(conn)
		go func() { // the leader's ping timer runs whatever its reading does (agentsocket.go)
			defer close(pinged)
			<-pingNow
			for range 3 {
				_ = conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second))
				time.Sleep(100 * time.Millisecond) //nolint:forbidigo // the pings' spacing
			}
		}()
		<-reading // slow: nothing is read until the test lets it
		for {
			kind, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if kind == websocket.BinaryMessage {
				received.Add(int64(len(data)))
			}
		}
	}))
	t.Cleanup(leader.Close)
	rhythm := quick
	rhythm.IdleTimeout, rhythm.CloseTimeout = time.Hour, time.Hour // only the leader's close ends the connection
	side := &agentSide{registry: prometheus.NewRegistry(), welcomes: make(chan protocol.Welcome, 1)}
	hello := testapplication.NewHello()
	agent, err := socket.New(&socket.Options{
		ServerURL: leader.URL, Key: "bld_key", Hello: func() protocol.Hello { return hello },
		Welcomed: func(welcome protocol.Welcome) { side.welcomes <- welcome }, Frame: func(string, []byte) error { return nil },
		Holding: side.holding.Load, Fence: func() {}, Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
		Registerer: side.registry, Namespace: "builder", Rhythm: rhythm,
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- agent.Run(ctx) }()
	generation := (<-side.welcomes).Generation
	require.Eventually(t, agent.Connected, 5*time.Second, time.Millisecond)
	for range frames {
		require.NoError(t, agent.SendBinary(generation, make([]byte, frameBytes))) // in the kernel's buffers, not read yet
	}

	stop()
	close(pingNow) // the agent's close is on its way; the leader pings before it reads any of it
	<-pinged
	close(reading)
	require.Equal(t, websocket.CloseGoingAway, testapplication.Receive(t, closed, 5*time.Second, "the stop's 1001, after every frame"))
	select {
	case err := <-ended:
		t.Fatalf("the agent ended the connection before the leader answered its close: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	close(answer)
	select {
	case err := <-ended:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("the leader's close did not end the connection")
	}
	require.Equal(t, int64(frames*frameBytes), received.Load(), "the leader has every frame")
}

// A leader that never answers the stop's close holds the agent no longer than CloseTimeout: then
// the agent ends the connection anyway, within the stop's bound (B86).
func TestALeaderThatNeverAnswersTheCloseIsLeftAfterTheCloseTimeout(t *testing.T) {
	t.Parallel()
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		conn.SetCloseHandler(func(int, string) error { <-hold; return nil }) // no answer, ever
		welcome(conn)
	})
	rhythm := quick
	rhythm.IdleTimeout, rhythm.CloseTimeout = time.Hour, 300*time.Millisecond
	side := run(t, fake.server.URL, "bld_key", rhythm)
	<-side.welcomes
	stopping := time.Now()
	side.stop()
	require.Less(t, time.Since(stopping), 2*time.Second, "ended at the close's bound")
	require.GreaterOrEqual(t, time.Since(stopping), 300*time.Millisecond, "after waiting for the leader's close")
}

// The agent's stop closes the connection by its own bound and says how it ended: answered when
// the leader's close came, then the socket dials no more; timed out when the stop's deadline
// passed first (B86).
func TestStopClosesByTheStopsBoundAndSaysHowTheConnectionEnded(t *testing.T) {
	t.Parallel()
	for name, testCase := range map[string]struct {
		answer, drop bool
		outcome      string
	}{
		"the leader answers":          {answer: true, outcome: socket.StopAnswered},
		"the leader never answers":    {outcome: socket.StopTimedOut},
		"the leader drops the socket": {drop: true, outcome: socket.StopEnded}, // a reset or an EOF, no deadline
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hold := make(chan struct{})
			t.Cleanup(func() { close(hold) })
			fake := newFrameServer(t, func(conn *websocket.Conn) {
				conn.SetCloseHandler(func(code int, _ string) error {
					if testCase.drop {
						return conn.UnderlyingConn().Close() // no answer: the connection just ends
					}
					if !testCase.answer {
						<-hold
						return nil
					}
					time.Sleep(600 * time.Millisecond) // a slow answer: the agent's pings (every 200 ms) must not end the wait
					return conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
				})
				welcome(conn)
			})
			rhythm := quick
			rhythm.IdleTimeout, rhythm.CloseTimeout = time.Hour, time.Hour // only the stop's deadline bounds the close
			side := run(t, fake.server.URL, "bld_key", rhythm)
			<-side.welcomes
			require.Eventually(t, side.socket.Connected, 5*time.Second, time.Millisecond)
			bound := 300 * time.Millisecond
			if testCase.answer || testCase.drop {
				bound = time.Minute // the end comes from the leader, long before this bound
			}
			ctx, cancel := context.WithTimeout(t.Context(), bound)
			defer cancel()

			stopping := time.Now()
			require.Equal(t, testCase.outcome, side.socket.Stop(ctx))
			require.Less(t, time.Since(stopping), 20*time.Second, "within the stop's bound, not the hour of the close's own")
			requireConnectionEnd(t, side, testCase.outcome)
			if testCase.answer {
				time.Sleep(200 * time.Millisecond) // a dial would come within the backoff (50 ms)
				fake.mutex.Lock()
				count := len(fake.dials)
				fake.mutex.Unlock()
				require.Equal(t, 1, count, "no dial after the stop")
			}
		})
	}
}

// requireConnectionEnd checks that the connection's event says how the stop's close ended.
func requireConnectionEnd(t *testing.T, side *agentSide, outcome string) {
	t.Helper()
	require.Eventually(t, func() bool { return len(side.connectionEvents()) == 1 }, 5*time.Second, time.Millisecond)
	event := side.connectionEvents()[0]
	agentFields, _ := event["agent"].(map[string]any)
	switch outcome {
	case socket.StopAnswered:
		require.EqualValues(t, websocket.CloseGoingAway, agentFields["close_code"], "the leader's answer, kept on the connection's event: %v", agentFields)
		require.NotContains(t, agentFields, "close_unanswered")
	case socket.StopTimedOut:
		require.Equal(t, true, agentFields["close_unanswered"], "%v", agentFields)
		require.Equal(t, true, event["degraded"])
		require.Equal(t, true, agentFields["close_timed_out"], "the close's bound: %v", agentFields)
	default:
		require.Equal(t, true, agentFields["close_unanswered"], "%v", agentFields)
		require.Equal(t, true, event["degraded"])
		require.NotContains(t, agentFields, "close_timed_out", "ended by the leader, not by a deadline")
	}
}

// welcomedOnce is a frame server that welcomes its first dial with fence as fenceSeconds, ends
// that connection and does next with every later one.
func welcomedOnce(t *testing.T, fence int, next func(conn *websocket.Conn)) *frameServer {
	t.Helper()
	var dials atomic.Int32
	return newFrameServer(t, func(conn *websocket.Conn) {
		if dials.Add(1) > 1 {
			next(conn)
			return
		}
		_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 600, FenceSeconds: protocol.FenceBound(fence)})
		closeWith(websocket.CloseGoingAway)(conn)
	})
}

// A confirmed resume closes a welcomed connection with 4503 while the server leads (B162): the
// agent is back after the backoff's first wait, idle or holding, not after a grown backoff.
func TestAWelcomedConnectionClosedByALeaderIsDialledAgainAtOnce(t *testing.T) {
	t.Parallel()
	for name, holding := range map[string]bool{"idle": false, "holding": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var dials atomic.Int32
			closed, returned := make(chan time.Time, 1), make(chan time.Time, 1)
			fake := newFrameServer(t, func(conn *websocket.Conn) {
				switch dials.Add(1) {
				case 1:
					_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 600, FenceSeconds: protocol.FenceBound(570)})
					closed <- time.Now()
					closeWith(protocol.CloseNotLeader)(conn)
				case 2:
					returned <- time.Now()
					welcome(conn)
				}
			})
			side := run(t, fake.server.URL, "bld_key", socket.Rhythm{}) // the agent's own waits
			side.holding.Store(holding)
			waited := (<-returned).Sub(<-closed)
			t.Logf("dialled again %s after the 4503", waited)
			require.Less(t, waited, 4*time.Second) // below the standby cap, 5 s, that a wait not begun anew would take
		})
	}
}

// The agent fences after the silence its welcome named, not its own (B85).
func TestTheAgentFencesAtTheWelcomesBound(t *testing.T) {
	t.Parallel()
	fake := welcomedOnce(t, 2, closeWith(protocol.CloseNotLeader))
	started := time.Now()
	side := run(t, fake.server.URL, "bld_key", quick) // its own bound: an hour
	<-side.welcomes
	require.Eventually(t, func() bool { return side.fences.Load() == 1 }, 10*time.Second, 10*time.Millisecond)
	require.GreaterOrEqual(t, time.Since(started), 2*time.Second, "not before the named second")
}

// A welcome without fenceSeconds, an older server's or one without standbys, restores the agent's
// own bound (B85).
func TestAWelcomeWithoutTheFieldRestoresTheAgentsOwnFence(t *testing.T) {
	t.Parallel()
	fake := welcomedOnce(t, 570, func(conn *websocket.Conn) {
		welcome(conn)
		closeWith(protocol.CloseReplaced)(conn) // dialled again at the backoff, not welcomed in time to matter
	})
	rhythm := quick
	rhythm.BackoffFirst, rhythm.BackoffCap, rhythm.FenceAfter = 3*time.Second, 3*time.Second, time.Second
	side := run(t, fake.server.URL, "bld_key", rhythm)
	<-side.welcomes
	<-side.welcomes
	require.Eventually(t, func() bool { return side.fences.Load() == 1 }, testapplication.AwaitDeadline, 10*time.Millisecond,
		"a second after the older server's welcome, not an hour after")
}

// Once a welcome named fenceSeconds an idle agent dials at least every StandbyCap, so it does not
// sleep through a takeover; without the field its backoff grows to BackoffCap as before (B85). The
// waits the socket chooses are read, not slept through.
func TestAnIdleAgentOfAServerWithStandbysDialsAtTheStandbyCap(t *testing.T) {
	t.Parallel()
	for name, expected := range map[string]struct {
		fence     int
		cappedLow bool
	}{"with fenceSeconds": {570, true}, "without": {0, false}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake := welcomedOnce(t, expected.fence, closeWith(protocol.CloseNotLeader))
			rhythm := quick
			rhythm.WelcomeTimeout = testapplication.AwaitDeadline // a dial on a loaded host is no failed one
			rhythm.BackoffFirst, rhythm.BackoffCap, rhythm.StandbyCap = 500*time.Millisecond, 3*time.Second, 200*time.Millisecond
			waits, record := chosenWaits()
			run(t, fake.server.URL, "bld_key", rhythm, record)

			var longest time.Duration
			for range 6 {
				longest = max(longest, testapplication.Receive(t, waits, testapplication.AwaitDeadline, "a wait between dials"))
			}

			if expected.cappedLow {
				require.LessOrEqual(t, longest, rhythm.StandbyCap)
			} else {
				require.GreaterOrEqual(t, longest, rhythm.BackoffCap)
			}
		})
	}
}

// chosenWaits hands a test each wait between two dials in place of waiting it: the socket stands
// until the test took it.
func chosenWaits() (<-chan time.Duration, func(*socket.Options)) {
	waits := make(chan time.Duration)
	return waits, func(options *socket.Options) {
		options.Wait = func(ctx context.Context, wait time.Duration) error {
			select {
			case waits <- wait:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

// The real server names the fence only with standbys, 30 s below its grace (B85).
func TestTheServersWelcomeNamesTheFenceOnlyWithStandbys(t *testing.T) {
	t.Parallel()
	for name, expected := range map[string]struct {
		standbys bool
		fence    int
	}{"with standbys": {true, 120}, "without": {false, 0}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, AgentStandbys: expected.standbys})
			_, key := application.IssueAgentKey(t, "agent-1")
			side := run(t, application.Server.URL, key, quick)
			require.EqualValues(t, expected.fence, (<-side.welcomes).FenceSeconds)
		})
	}
}

// A welcome whose fence does not fit its grace is a protocol fault: the agent closes with 1007 and
// keeps its own bound (B85).
func TestAFenceThatDoesNotFitTheGraceClosesWith1007(t *testing.T) {
	t.Parallel()
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 150, FenceSeconds: 3600})
	})
	side := run(t, fake.server.URL, "bld_key", quick)
	require.Equal(t, websocket.CloseInvalidFramePayloadData, <-fake.codes)
	require.Empty(t, side.welcomes)
}

// The standby cap bounds the time from one dial's start to the next's: what a refused dial took
// is off the wait that follows it (B85).
func TestTheStandbyCapCountsFromTheDialsStart(t *testing.T) {
	t.Parallel()
	const slow, standbyCap = 300 * time.Millisecond, time.Second
	fake := welcomedOnce(t, 570, func(conn *websocket.Conn) {
		time.Sleep(slow)
		closeWith(protocol.CloseNotLeader)(conn)
	})
	rhythm := quick
	rhythm.BackoffFirst, rhythm.BackoffCap, rhythm.StandbyCap = 5*time.Second, 5*time.Second, standbyCap
	waits := make(chan time.Duration, 16)
	run(t, fake.server.URL, "bld_key", rhythm, func(options *socket.Options) {
		options.Wait = func(ctx context.Context, wait time.Duration) error {
			select {
			case waits <- wait:
			default:
			}
			select {
			case <-time.After(10 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	})
	require.LessOrEqual(t, <-waits, standbyCap, "after the welcomed connection")
	require.LessOrEqual(t, <-waits, standbyCap-slow, "after a refusal that took %s", slow)
}

// The standby cap holds after every refusal of an installation with standbys, not only after those
// the next dial may heal at once (B85).
func TestTheStandbyCapHoldsAfterEveryRefusal(t *testing.T) {
	t.Parallel()
	for _, code := range []int{protocol.CloseUnauthorized, protocol.CloseVersion, protocol.CloseServerExecutes, protocol.CloseReplaced} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()
			fake := welcomedOnce(t, 570, closeWith(code))
			rhythm := quick
			rhythm.BackoffFirst, rhythm.BackoffCap, rhythm.StandbyCap = 5*time.Second, 5*time.Second, time.Second
			waits := make(chan time.Duration, 16)
			run(t, fake.server.URL, "bld_key", rhythm, func(options *socket.Options) {
				options.Wait = func(ctx context.Context, wait time.Duration) error {
					select {
					case waits <- wait:
					default:
					}
					select {
					case <-time.After(10 * time.Millisecond):
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			})
			for range 3 {
				require.LessOrEqual(t, <-waits, time.Second)
			}
		})
	}
}

// A connection replaced at once counts its dial's time in the standby cap like a refused one (B85).
func TestAReplacedConnectionsTimeCountsInTheStandbyCap(t *testing.T) {
	t.Parallel()
	const lasted, standbyCap = 300 * time.Millisecond, time.Second
	fake := newFrameServer(t, func(conn *websocket.Conn) {
		_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 600, FenceSeconds: 570})
		time.Sleep(lasted)
		closeWith(protocol.CloseReplaced)(conn)
	})
	rhythm := quick
	rhythm.BackoffFirst, rhythm.BackoffCap, rhythm.StandbyCap = 5*time.Second, 5*time.Second, standbyCap
	waits := make(chan time.Duration, 16)
	run(t, fake.server.URL, "bld_key", rhythm, func(options *socket.Options) {
		options.Wait = func(ctx context.Context, wait time.Duration) error {
			select {
			case waits <- wait:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		}
	})
	require.LessOrEqual(t, <-waits, standbyCap-lasted)
}

// The wait before the next dial after a handshake the server refused (B82, B85, B164): a standby's
// 503 keeps the standby cap; a rate limit is waited as asked, under the backoff's cap; while the
// agent holds a running run it dials every holding cap; where the standby cap and a rate limit both
// apply, the shorter one wins, and it is never no wait.
func TestTheWaitAfterARefusedHandshake(t *testing.T) {
	t.Parallel()
	const second = time.Second
	rhythm := quick
	rhythm.BackoffCap, rhythm.StandbyCap = 10*second, 2*second
	for name, row := range map[string]struct {
		standbys, holding, stalls bool
		status                    int
		retryAfter                string
		standbyCap                time.Duration // the rhythm's where 0
		atLeast, atMost           time.Duration
	}{
		"a standby's 503":                        {standbys: true, status: http.StatusServiceUnavailable, retryAfter: "3", atMost: second},
		"a standby's 503 while holding":          {standbys: true, holding: true, status: http.StatusServiceUnavailable, retryAfter: "3", atMost: rhythm.HoldingCap},
		"a rate limit past the standby cap":      {standbys: true, status: http.StatusTooManyRequests, retryAfter: "3", atLeast: rhythm.StandbyCap, atMost: rhythm.StandbyCap},
		"a rate limit within the standby cap":    {standbys: true, status: http.StatusTooManyRequests, retryAfter: "1", atLeast: second, atMost: second + second/5},
		"a rate limit while holding":             {standbys: true, holding: true, status: http.StatusTooManyRequests, retryAfter: "3", atLeast: rhythm.HoldingCap, atMost: rhythm.HoldingCap},
		"a rate limit slower than the cap":       {standbys: true, stalls: true, status: http.StatusTooManyRequests, retryAfter: "3", standbyCap: 200 * time.Millisecond, atLeast: 200 * time.Millisecond, atMost: 200 * time.Millisecond},
		"without standbys, a 503":                {status: http.StatusServiceUnavailable, retryAfter: "3", atMost: second},
		"without standbys, a rate limit":         {status: http.StatusTooManyRequests, retryAfter: "3", atLeast: 3 * second, atMost: 3*second + 3*second/5},
		"without standbys, a rate limit holding": {holding: true, status: http.StatusTooManyRequests, retryAfter: "3", atLeast: rhythm.HoldingCap, atMost: rhythm.HoldingCap},
		"without standbys, a stalled rate limit": {stalls: true, status: http.StatusTooManyRequests, retryAfter: "3", atLeast: 3 * second, atMost: 3*second + 3*second/5},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fence := 0
			if row.standbys {
				fence = 570
			}
			rhythm := rhythm
			rhythm.StandbyCap = cmp.Or(row.standbyCap, rhythm.StandbyCap)
			if row.stalls {
				rhythm.WelcomeTimeout = 2 * second // the deadline that ends the stalled dial
			}
			server := welcomesThenRefuses(t, fence, row.status, row.retryAfter, row.stalls)
			waits := make(chan time.Duration, 1)
			var dials atomic.Int32
			run(t, server.URL, "bld_key", rhythm, func(options *socket.Options) {
				options.Holding = func() bool { return row.holding }
				options.Wait = func(ctx context.Context, wait time.Duration) error {
					if dials.Add(1) == 1 {
						return nil // after the welcomed connection
					}
					select {
					case waits <- wait:
					default:
					}
					<-ctx.Done()
					return ctx.Err()
				}
			})
			select {
			case wait := <-waits:
				require.GreaterOrEqual(t, wait, row.atLeast)
				require.LessOrEqual(t, wait, row.atMost)
				require.Positive(t, wait)
			case <-time.After(testapplication.AwaitDeadline):
				t.Fatal("no wait after the refusal")
			}
		})
	}
}

// welcomesThenRefuses welcomes its first dial with fence as fenceSeconds and ends that connection;
// every later handshake it answers with status and retryAfter, and stalls leaves that answer open.
func welcomesThenRefuses(t *testing.T, fence, status int, retryAfter string, stalls bool) *httptest.Server {
	t.Helper()
	welcoming := welcomedOnce(t, fence, nil)
	ended := make(chan struct{})
	var dials atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if dials.Add(1) == 1 {
			welcoming.server.Config.Handler.ServeHTTP(writer, request)
			return
		}
		writer.Header().Set("Retry-After", retryAfter)
		if !stalls {
			writer.WriteHeader(status)
			return
		}
		writer.Header().Set("Content-Length", "64")
		writer.WriteHeader(status)
		writer.(http.Flusher).Flush() //nolint:forcetypeassert // httptest's writer flushes
		<-ended
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(ended) }) // before the server's Close
	return server
}
