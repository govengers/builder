package service_test

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// frameTypes are the types of every message the protocol declares, read from its source, so that
// one added later is walked over without being named here.
func frameTypes(t *testing.T) []string {
	t.Helper()
	source, err := parser.ParseFile(token.NewFileSet(), "../agent/protocol/protocol.go", nil, 0)
	require.NoError(t, err)
	types := []string{}
	ast.Inspect(source, func(node ast.Node) bool {
		declared, found := node.(*ast.ValueSpec)
		if !found || !strings.HasPrefix(declared.Names[0].Name, "Type") {
			return true
		}
		value, err := strconv.Unquote(declared.Values[0].(*ast.BasicLit).Value)
		require.NoError(t, err)
		types = append(types, value)
		return true
	})
	require.Contains(t, types, protocol.TypeStale)
	require.Contains(t, types, protocol.TypeLogEnd)
	return types
}

// gateKeys are one key bound to a project, which takes the assignment allowed alone; unread has
// the record not answer.
type gateKeys struct {
	allowed, foreign uuid.UUID
	unread           atomic.Bool
	asked            atomic.Int64
}

func (*gateKeys) ByID(_ context.Context, id uuid.UUID) (*model.APIKey, error) {
	return &model.APIKey{ID: id, Role: model.RoleAgent, Projects: model.KeyProjects{"builder"}}, nil
}

func (k *gateKeys) AllowsAssignment(_ context.Context, _, assignment uuid.UUID) (bool, bool, error) {
	k.asked.Add(1)
	if k.unread.Load() {
		return false, false, errors.New("the record does not answer")
	}
	return assignment == k.allowed, assignment == k.allowed || assignment == k.foreign, nil
}

// frameLog is an observer that keeps which frames reached it.
type frameLog struct {
	mutex  sync.Mutex
	frames []string
}

func (l *frameLog) add(frame string) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.frames = append(l.frames, frame)
}

func (l *frameLog) taken() []string {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	frames := l.frames
	l.frames = nil
	return frames
}

func (*frameLog) Connected(context.Context, uuid.UUID, int64, model.AgentConnection, service.AgentConnection) (service.AgentWelcome, error) {
	return service.AgentWelcome{}, nil
}

func (l *frameLog) Received(_ uuid.UUID, _ int64, frameType string, _ []byte) error {
	l.add(frameType)
	return nil
}

func (l *frameLog) ReceivedLog(uuid.UUID, int64, []byte) error {
	l.add("log bytes")
	return nil
}

func (*frameLog) Disconnected(uuid.UUID, int64) {}
func (*frameLog) PoolChanged()                  {}
func (*frameLog) Leading()                      {}
func (*frameLog) Revoked(uuid.UUID)             {}
func (*frameLog) Owners() []uuid.UUID           { return nil }

// gateLeadership is a leadership a test pauses.
type gateLeadership struct{ paused atomic.Bool }

func (l *gateLeadership) Available() error {
	if l.paused.Load() {
		return leadership.ErrNotLeading
	}
	return nil
}

func (*gateLeadership) Epoch() int64                  { return 1 }
func (*gateLeadership) Confirm(context.Context) error { return nil }

func (*gateLeadership) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(ctx)
}

// gated is a connection of a bound key at a hub that observes what the gate lets through.
type gated struct {
	hub        *service.AgentHub
	keys       *gateKeys
	observed   *frameLog
	connection *recordedConnection
	agent      uuid.UUID
	generation int64
}

func gatedConnection(t *testing.T, leader service.AgentLeadership) *gated {
	t.Helper()
	made := &gated{keys: &gateKeys{allowed: uuid.New(), foreign: uuid.New()}, observed: &frameLog{}, connection: &recordedConnection{}, agent: uuid.New()}
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: &scriptedRecords{generations: []int64{1}}, AgentKeys: made.keys, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
		Grace: time.Minute, Registerer: prometheus.NewRegistry(), PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy, Leadership: leader,
	})
	require.NoError(t, err)
	hub.SetObserver(made.observed)
	made.hub = hub
	made.generation, _, err = hub.Connect(t.Context(), made.agent, model.AgentConnection{Session: uuid.New()}, made.connection)
	require.NoError(t, err)
	return made
}

func (g *gated) log(t *testing.T, assignment uuid.UUID) {
	t.Helper()
	require.NoError(t, g.hub.ReceiveLog(g.agent, g.generation, protocol.EncodeLog(protocol.LogBytes{Assignment: assignment, Fence: 1, Data: []byte("x")})))
}

// Every message that names an assignment passes one gate: of a connection whose key is bound, only
// those of an assignment the key allows reach what acts on them; one it cannot tell of is refused,
// and a record that does not answer closes the connection (B175).
func TestEveryFrameNamingAnAssignmentIsHeldToTheKeysProjects(t *testing.T) {
	t.Parallel()
	made := gatedConnection(t, nil)
	hub, keys, observed, connection, agent, generation := made.hub, made.keys, made.observed, made.connection, made.agent, made.generation
	send := func(assignment uuid.UUID) []string {
		t.Helper()
		for _, frameType := range frameTypes(t) {
			if frameType != protocol.TypePool { // the hub's own, which names no assignment and never reaches the observer
				require.NoError(t, hub.Receive(agent, generation, frameType, []byte(`{"type":"`+frameType+`","assignment":"`+assignment.String()+`"}`)))
			}
		}
		made.log(t, assignment)
		return observed.taken()
	}

	require.Len(t, send(keys.allowed), len(frameTypes(t)), "every type but pool, and the log bytes")
	require.Empty(t, send(keys.foreign))
	require.Empty(t, send(uuid.New()), "one the record does not have")
	require.Zero(t, connection.closed())
	require.NoError(t, hub.Receive(agent, generation, protocol.TypeCapacity, []byte(`{"type":"capacity"}`)))
	require.Equal(t, []string{protocol.TypeCapacity}, observed.taken(), "a frame that names none passes")
	keys.unread.Store(true)
	require.Empty(t, send(uuid.New()))
	require.Equal(t, protocol.CloseTryAgain, connection.closed())
}

// A refusal is kept for the connection, one of an assignment the record does not have too, so a
// repeated frame asks nothing; an agent can invent only so many the hub keeps (B175).
func TestTheGatesRefusalsAreKeptAndBounded(t *testing.T) {
	t.Parallel()
	gated := gatedConnection(t, nil)
	invented := uuid.New()

	for range 3 {
		gated.log(t, invented)
		gated.log(t, gated.keys.foreign)
	}
	require.Equal(t, int64(2), gated.keys.asked.Load())

	for range 2000 {
		gated.log(t, uuid.New())
	}
	over := uuid.New()
	gated.log(t, over)
	asked := gated.keys.asked.Load()
	gated.log(t, over)
	require.Equal(t, asked+1, gated.keys.asked.Load(), "past the bound none more is kept")
	require.Empty(t, gated.observed.taken())
}

// A paused leader, which cannot read the key, keeps the connection and lets no frame through; once
// it leads again it closes it, so the agent says what was dropped anew (B81, B175).
func TestAPausedLeadersGateKeepsTheConnectionUntilItLeadsAgain(t *testing.T) {
	t.Parallel()
	leader := &gateLeadership{}
	gated := gatedConnection(t, leader)
	leader.paused.Store(true)
	gated.keys.unread.Store(true)

	gated.log(t, gated.keys.allowed)

	require.Empty(t, gated.observed.taken())
	require.Zero(t, gated.connection.closed())
	leader.paused.Store(false)
	gated.keys.unread.Store(false)
	gated.hub.Restored()
	require.Eventually(t, func() bool { return gated.connection.closed() == protocol.CloseNotLeader }, 5*time.Second, 10*time.Millisecond)
}
