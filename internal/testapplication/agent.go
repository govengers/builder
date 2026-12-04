package testapplication

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// AgentGrace is the grace of a test application's hub (B85's lower bound).
const AgentGrace = 75 * time.Second

// newAgents wires the hub on a change feed of its own and the agents' socket, as the server does.
func (a *Application) newAgents(t *testing.T, repositories *Repositories, rhythm controller.AgentRhythm) {
	t.Helper()
	pool := a.Pool
	listener, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
		},
	})
	require.NoError(t, err)
	var leader service.AgentLeadership
	if a.Leader != nil {
		leader = a.Leader
	}
	a.AgentMetrics = prometheus.NewRegistry()
	a.Agents, err = service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: repositories.Agents, AgentKeys: repositories.Keys, Leadership: leader, ChangeFeed: a.feed(listener),
		Emitter: a.Events, Grace: AgentGrace, Registerer: a.AgentMetrics, Namespace: server.Namespace,
	})
	require.NoError(t, err)
	a.AgentSockets, err = controller.NewAgentSocketController(&controller.AgentSocketControllerOptions{
		AgentHub: a.Agents, KeyService: a.Keys, Rhythm: rhythm,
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
	dispatch, err := service.NewAgentDispatch(&service.AgentDispatchOptions{
		AgentHub: a.Agents, RunService: a.Runs, Logs: execution.Logs, Emitter: a.Events, RecordAttemptTimeout: options.RecordAttemptTimeout,
		Stages: execution.Executions, Registerer: metrics, Namespace: server.Namespace,
		AfterFunc: options.AgentAfterFunc,
	})
	require.NoError(t, err)
	return dispatch
}

// IssueAgentKey issues a key of the role agent and answers its id and secret.
func (a *Application) IssueAgentKey(t *testing.T, name string) (uuid.UUID, string) {
	t.Helper()
	return a.IssueKey(t, name, model.RoleAgent)
}

// FakeAgent is an agent's side of the agents' socket for the tests (B82): it dials, says hello
// and reads and writes frames as a test says, on a real socket.
type FakeAgent struct {
	t          *testing.T
	Connection *websocket.Conn
	// Welcome is the leader's answer to Hello.
	Welcome protocol.Welcome
}

// AgentDial are a fake agent's dial: its key, and the subprotocols it offers (the version's when
// empty).
type AgentDial struct {
	Key          string
	Subprotocols []string
	// WriteBufferSize, when set, bounds the dialer's write buffer: a larger message goes out in
	// several frames.
	WriteBufferSize int
}

// DialAgent dials the agents' socket of the application as dial says.
func (a *Application) DialAgent(t *testing.T, dial AgentDial) *FakeAgent {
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
	url := "ws" + strings.TrimPrefix(a.Server.URL, "http") + controller.AgentSocketRoute
	connection, response, err := dialer.DialContext(t.Context(), url, header)
	require.NoError(t, err)
	_ = response.Body.Close()
	t.Cleanup(func() { _ = connection.Close() })
	return &FakeAgent{t: t, Connection: connection}
}

// NewHello is a valid hello of a fresh session with two slots.
func NewHello() protocol.Hello {
	return protocol.Hello{
		Type: protocol.TypeHello, Session: uuid.New(), Version: "test", Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512},
		Capacity: protocol.Capacity{Runs: 2}, Occupied: []uuid.UUID{}, Holding: []json.RawMessage{}, Abandoned: []protocol.RunFence{},
	}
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

// SendRaw writes data as a text frame as it is.
func (f *FakeAgent) SendRaw(data string) {
	f.t.Helper()
	require.NoError(f.t, f.Connection.WriteMessage(websocket.TextMessage, []byte(data)))
}

// Hello says hello and reads the welcome.
func (f *FakeAgent) Hello(hello protocol.Hello) protocol.Welcome {
	f.t.Helper()
	f.Send(hello)
	data := f.ReadText()
	require.NoError(f.t, protocol.Decode(data, &f.Welcome), string(data))
	return f.Welcome
}

// ReadText reads the next text frame, answering the server's pings on the way.
func (f *FakeAgent) ReadText() []byte {
	f.t.Helper()
	require.NoError(f.t, f.Connection.SetReadDeadline(time.Now().Add(20*time.Second)))
	for {
		kind, data, err := f.Connection.ReadMessage()
		require.NoError(f.t, err)
		if kind == websocket.TextMessage {
			return data
		}
	}
}

// AwaitClose reads until the server closes the connection and answers its close code.
func (f *FakeAgent) AwaitClose() int {
	f.t.Helper()
	require.NoError(f.t, f.Connection.SetReadDeadline(time.Now().Add(30*time.Second)))
	for {
		_, _, err := f.Connection.ReadMessage()
		if err == nil {
			continue
		}
		var closed *websocket.CloseError
		if errors.As(err, &closed) {
			return closed.Code
		}
		f.t.Fatalf("the connection ended without a close frame: %v", err)
	}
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
			require.NoError(f.t, json.Unmarshal(data, frame), string(data))
			return
		}
	}
}

// Capacity sends a count of the agent's slots.
func (f *FakeAgent) Capacity(runs, free int, seenSeq int64) {
	f.t.Helper()
	f.Send(protocol.CapacityReport{Type: protocol.TypeCapacity, Runs: runs, Free: free, SeenSeq: seenSeq, Occupied: []uuid.UUID{}})
}
