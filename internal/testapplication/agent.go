package testapplication

import (
	"cmp"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// AgentGrace is the grace of a test application's hub (B85's lower bound).
const AgentGrace = 75 * time.Second

// AgentStandbyGrace is the grace of one with ExecutionOptions.AgentStandbys (B85's lower bound
// with standbys).
const AgentStandbyGrace = 150 * time.Second

// newAgents wires the hub on a change feed of its own and the agents' socket, as the server does;
// the socket's welcome names the application's bounds of a workspace, and it refuses every agent
// when the server executes the runs itself (ExecutionOptions.ServerExecutes).
func (a *Application) newAgents(t *testing.T, repositories *Repositories, options ExecutionOptions) {
	t.Helper()
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: a.listen(),
	})
	require.NoError(t, err)
	var leader service.AgentLeadership
	if a.Leader != nil {
		leader = a.Leader
	}
	a.AgentMetrics = prometheus.NewRegistry()
	grace := AgentGrace
	if options.AgentStandbys {
		grace = AgentStandbyGrace
	}
	a.Agents, err = service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: repositories.Agents, AgentKeys: repositories.Keys, Leadership: leader, ChangeFeed: a.feed(listener),
		Emitter: a.Events, Grace: grace, Standbys: options.AgentStandbys, PoolProjects: repositories.Projects, Registerer: a.AgentMetrics, Namespace: server.Namespace,
		ExecutionPolicy: service.AgentExecutionPolicy(treeBounds(options)),
	})
	require.NoError(t, err)
	a.AgentSockets, err = controller.NewAgentSocketController(&controller.AgentSocketControllerOptions{
		AgentHub: a.Agents, KeyService: a.Keys, Rhythm: options.AgentRhythm, WorkspaceBounds: treeBounds(options), ServerExecutes: options.ServerExecutes,
	})
	require.NoError(t, err)
}

// agentDispatch is the dispatcher's Agents of an application that dispatches to agents, nil for
// M1's executor.
func (a *Application) agentDispatch(t *testing.T, options ExecutionOptions, execution *Execution, metrics prometheus.Registerer) service.Agents {
	t.Helper()
	if !options.OnAgents {
		return nil
	}
	var promises service.GracePromises // as the server: with or without standbys
	if a.Leader != nil {
		kept, err := repository.NewGracePromises(a.Pool, a.Leader.Epoch)
		require.NoError(t, err)
		promises = kept
	}
	dispatch, err := service.NewAgentDispatch(&service.AgentDispatchOptions{
		GracePromises: promises,
		AgentHub:      a.Agents, RunService: a.Runs, Logs: execution.Logs, Emitter: a.Events, RecordAttemptTimeout: options.RecordAttemptTimeout,
		Assignable: options.Assignable, Stages: execution.Executions, Registerer: metrics, Namespace: server.Namespace,
		AfterFunc: options.AgentAfterFunc, ImageWait: cmp.Or(options.AgentImageWait, -1), PullWait: options.AgentPullWait, VerdictBackoff: options.AgentVerdictBackoff, Units: options.AgentUnits, CacheWriters: a.Keys,
		Mender: execution.Mender,
	})
	require.NoError(t, err)
	if options.Dispatched != nil {
		options.Dispatched(dispatch)
	}
	return dispatch
}

// IssueAgentKey issues a key of the role agent and answers its id and secret.
func (a *Application) IssueAgentKey(t *testing.T, name string) (uuid.UUID, string) {
	t.Helper()
	return a.IssueKey(t, name, model.RoleAgent)
}

// FakeAgent is an agent's side of the agents' socket for the tests (B82): it dials, says hello
// and reads and writes frames as a test says, on a real socket. A reader of its own takes every
// frame as it comes, so the agent answers the server's pings while a test does something else for
// longer than the server's idle bound, as a real agent does; the test reads the frames it queued.
type FakeAgent struct {
	session    uuid.UUID // its hello's, guarded by mutex
	t          *testing.T
	Connection *websocket.Conn
	// Welcome is the leader's answer to Hello.
	Welcome protocol.Welcome

	mutex   sync.Mutex
	frames  [][]byte      // text frames read and not yet taken
	done    bool          // the reader ended; err says why
	err     error         // set with done
	arrived chan struct{} // wakes a read: a frame was queued
	ended   chan struct{} // wakes a read and the test's end: the reader ended
	// waiting, when set, runs when a read found nothing and is about to wait (a test of Next).
	waiting func()
	// closeHeard is closed when the server's close frame came to an agent that withholds its answer.
	closeHeard chan struct{}
	pongs      chan string
}

// AgentDial are a fake agent's dial: its key, and the subprotocols it offers (the version's when
// empty).
type AgentDial struct {
	Key          string
	Subprotocols []string
	// WriteBufferSize, when set, bounds the dialer's write buffer: a larger message goes out in
	// several frames.
	WriteBufferSize int
	// Silent agents answer no ping: the server hears nothing from them after their last frame.
	Silent bool
	// WithholdClose agents do not answer the server's close by themselves: the test answers it with
	// AnswerClose, and may send frames before it.
	WithholdClose bool
}

// ErrNoFrame is a read that found no frame within its bound.
var ErrNoFrame = errors.New("no frame from the server within the bound")

// DialAgent dials the agents' socket of the application as dial says.
func (a *Application) DialAgent(t *testing.T, dial AgentDial) *FakeAgent {
	t.Helper()
	return DialAgentAt(t, a.Server.URL, dial)
}

// DialAgentAt is DialAgent for the server at serverURL, such as a built one.
func DialAgentAt(t *testing.T, serverURL string, dial AgentDial) *FakeAgent {
	t.Helper()
	subprotocols := dial.Subprotocols
	if subprotocols == nil {
		subprotocols = []string{protocol.Subprotocol}
	}
	dialer := websocket.Dialer{Subprotocols: subprotocols, HandshakeTimeout: 5 * time.Second, WriteBufferSize: dial.WriteBufferSize}
	header := http.Header{}
	if dial.Key != "" {
		header.Set("Authorization", "Bearer "+dial.Key)
	}
	url := "ws" + strings.TrimPrefix(serverURL, "http") + controller.AgentSocketRoute
	connection, response, err := dialer.DialContext(t.Context(), url, header)
	require.NoError(t, err)
	_ = response.Body.Close()
	return newFakeAgent(t, connection, dial)
}

// newFakeAgent starts the reader of an agent's connection; the test's end closes it.
func newFakeAgent(t *testing.T, connection *websocket.Conn, dial AgentDial) *FakeAgent {
	t.Helper()
	agent := &FakeAgent{t: t, Connection: connection, arrived: make(chan struct{}, 1), ended: make(chan struct{}), closeHeard: make(chan struct{})}
	if dial.Silent {
		connection.SetPingHandler(func(string) error { return nil })
	}
	agent.pongs = make(chan string, 8)
	connection.SetPongHandler(func(data string) error {
		select {
		case agent.pongs <- data:
		default: // nobody awaits so many
		}
		return nil
	})
	if dial.WithholdClose {
		connection.SetCloseHandler(func(int, string) error { close(agent.closeHeard); return nil })
	}
	go agent.read()
	t.Cleanup(func() {
		_ = connection.Close()
		<-agent.ended
	})
	return agent
}

// read takes every frame of the connection until it ends; the default ping handler answers the
// server's pings on the way.
func (f *FakeAgent) read() {
	defer close(f.ended)
	for {
		kind, data, err := f.Connection.ReadMessage()
		f.mutex.Lock()
		if err != nil {
			f.err, f.done = err, true
			f.mutex.Unlock()
			return
		}
		if kind == websocket.TextMessage {
			f.frames = append(f.frames, data)
		}
		f.mutex.Unlock()
		select {
		case f.arrived <- struct{}{}:
		default:
		}
	}
}

// Next takes the next text frame the server sent within within: ErrNoFrame when none came, the
// connection's end (a *websocket.CloseError for a close frame) once every frame before it was
// taken. The queue and the end are read together under the mutex; the channels only wake.
func (f *FakeAgent) Next(within time.Duration) ([]byte, error) {
	timer := time.NewTimer(within)
	defer timer.Stop()
	for {
		f.mutex.Lock()
		if len(f.frames) > 0 {
			data := f.frames[0]
			f.frames = f.frames[1:]
			session := f.session
			f.mutex.Unlock()
			if !remember(session, data) {
				continue
			}
			return data, nil
		}
		done, err := f.done, f.err
		f.mutex.Unlock()
		if done {
			return nil, err
		}
		if f.waiting != nil {
			f.waiting()
		}
		select {
		case <-f.arrived:
		case <-f.ended:
		case <-timer.C:
			return nil, ErrNoFrame
		}
	}
}

// NewHello is a valid hello of a fresh session with two slots.
func NewHello() protocol.Hello {
	return protocol.Hello{
		Type: protocol.TypeHello, Session: uuid.New(), Version: "test", Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
		Limits:   protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512},
		Capacity: protocol.Capacity{Runs: 2}, Occupied: []uuid.UUID{}, Holding: []json.RawMessage{}, Abandoned: []protocol.AssignmentFence{},
		Capabilities: []string{protocol.CapabilityPartFiles},
	}
}

// CloseHeard waits until the server's close came to an agent that withholds its answer.
func (f *FakeAgent) CloseHeard() {
	f.t.Helper()
	select {
	case <-f.closeHeard:
	case <-time.After(30 * time.Second):
		f.t.Fatal("the server sent no close within 30 s")
	}
}

// AnswerClose answers the server's close, as a real agent's socket does once it read it.
func (f *FakeAgent) AnswerClose() {
	f.t.Helper()
	require.NoError(f.t, f.Connection.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(5*time.Second)))
}

// Send writes frame as a text frame.
func (f *FakeAgent) Send(frame any) {
	f.t.Helper()
	require.NoError(f.t, f.Connection.WriteJSON(frame))
}

// SendLog writes log bytes as a binary frame (B89).
func (f *FakeAgent) SendLog(log protocol.LogBytes) {
	f.t.Helper()
	require.NoError(f.t, f.Connection.WriteMessage(websocket.BinaryMessage, protocol.EncodeLog(log)))
}

// SendUnlessClosed writes frame as a text frame, unless the connection already answered the
// server's close: a dial the server may refuse before its frame (a revoked key, read after the
// upgrade) then ends with that close, which AwaitClose reads. Any other failure of the write fails
// the test.
func (f *FakeAgent) SendUnlessClosed(frame any) {
	f.t.Helper()
	if err := f.Connection.WriteJSON(frame); err != nil && !errors.Is(err, websocket.ErrCloseSent) {
		require.NoError(f.t, err)
	}
}

// AwaitTaken returns once the server has dealt with every frame sent before: it answers a ping
// only when it reads it, which is behind the handling of each earlier frame. What a frame starts on
// a goroutine of the server's own is not waited for. One goroutine of a test at a time.
func (f *FakeAgent) AwaitTaken() {
	f.t.Helper()
	nonce := uuid.NewString()
	require.NoError(f.t, f.Connection.WriteControl(websocket.PingMessage, []byte(nonce), time.Now().Add(5*time.Second)))
	deadline := time.After(AwaitDeadline)
	for {
		select {
		case answered := <-f.pongs:
			if answered == nonce {
				return
			}
		case <-f.ended:
			f.t.Fatal("the connection ended before the server took its frames")
		case <-deadline:
			f.t.Fatal("the server did not answer the ping")
		}
	}
}

// SendRaw writes data as a text frame as it is.
func (f *FakeAgent) SendRaw(data string) {
	f.t.Helper()
	require.NoError(f.t, f.Connection.WriteMessage(websocket.TextMessage, []byte(data)))
}

// Hello says hello and reads the welcome.
func (f *FakeAgent) Hello(hello protocol.Hello) protocol.Welcome {
	f.t.Helper()
	f.mutex.Lock()
	f.session = hello.Session
	f.mutex.Unlock()
	f.Send(hello)
	data := f.ReadText()
	require.NoError(f.t, protocol.Decode(data, &f.Welcome), string(data))
	takeWelcome(hello.Session, &f.Welcome)
	return f.Welcome
}

// ReadText reads the next text frame.
func (f *FakeAgent) ReadText() []byte {
	f.t.Helper()
	data, err := f.Next(20 * time.Second)
	require.NoError(f.t, err)
	return data
}

// AwaitClose waits until the server closes the connection and answers its close code; text frames
// on the way are skipped.
func (f *FakeAgent) AwaitClose() int {
	f.t.Helper()
	select {
	case <-f.ended:
	case <-time.After(30 * time.Second):
		f.t.Fatal("the server did not close the connection within 30 s")
	}
	f.mutex.Lock()
	err := f.err
	f.mutex.Unlock()
	var closed *websocket.CloseError
	if errors.As(err, &closed) {
		return closed.Code
	}
	f.t.Fatalf("the connection ended without a close frame: %v", err)
	return 0
}

// Read reads text frames until one of frameType and decodes it into frame; other frames on the way
// are skipped.
func (f *FakeAgent) Read(frameType string, frame any) {
	f.t.Helper()
	for {
		data := f.ReadText()
		got, err := protocol.TypeOf(data)
		require.NoError(f.t, err, string(data))
		if got == frameType {
			require.NoError(f.t, protocol.DecodeFrame(data, frame), string(data)) // the leader's frames held to the protocol
			return
		}
	}
}

// Capacity sends a count of the agent's slots.
func (f *FakeAgent) Capacity(runs, free int, seenSeq int64) {
	f.t.Helper()
	f.Send(protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: runs, Free: free, SeenSeq: seenSeq, Occupied: []uuid.UUID{}})
}
