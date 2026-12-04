package service_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// scriptedRecords answers the generations a test scripts, one per Connect.
type scriptedRecords struct {
	mutex       sync.Mutex
	generations []int64
}

func (r *scriptedRecords) Connect(context.Context, uuid.UUID, model.AgentConnection) (int64, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	next := r.generations[0]
	r.generations = r.generations[1:]
	return next, nil
}

func (*scriptedRecords) Disconnect(context.Context, uuid.UUID, int64) error { return nil }

func (*scriptedRecords) Stale(context.Context, map[uuid.UUID]int64) ([]model.AgentGeneration, bool, error) {
	return nil, false, nil
}

func (*scriptedRecords) List(context.Context) ([]model.Agent, error) { return nil, nil }

// activeKeys answers every key as an active agent key.
type activeKeys struct{}

func (activeKeys) ByID(_ context.Context, id uuid.UUID) (*model.APIKey, error) {
	return &model.APIKey{ID: id, Role: model.RoleAgent}, nil
}

// quietFeed delivers nothing until ctx ends.
type quietFeed struct{}

func (quietFeed) Run(ctx context.Context, _ func(livewire.Change), _ func()) error {
	<-ctx.Done()
	return ctx.Err()
}

// recordedConnection records its close code.
type recordedConnection struct {
	mutex sync.Mutex
	code  int
}

func (c *recordedConnection) Close(code int, _ string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.code == 0 {
		c.code = code
	}
}

func (*recordedConnection) Send(any) error { return nil }

func (c *recordedConnection) closed() int {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.code
}

// A connect whose generation the record raised before a newer one's, which connected and left
// meanwhile, is not admitted: the generation never goes back (B82).
func TestAnAgentsGenerationNeverGoesBack(t *testing.T) {
	t.Parallel()
	records := &scriptedRecords{generations: []int64{2, 1}}
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
		Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	key := uuid.New()
	newer, older := &recordedConnection{}, &recordedConnection{}

	generation, _, err := hub.Connect(t.Context(), key, model.AgentConnection{Session: uuid.New()}, newer)
	require.NoError(t, err)
	require.Equal(t, int64(2), generation)
	hub.Disconnect(t.Context(), key, 2, service.DisconnectClosed)

	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Session: uuid.New()}, older)
	require.NoError(t, err)
	require.Equal(t, protocol.CloseReplaced, older.closed(), "generation 1 after generation 2 is closed")
	require.False(t, hub.Current(key, 1))
}

// unreadableKeys fails every read of a key.
type unreadableKeys struct{}

func (unreadableKeys) ByID(context.Context, uuid.UUID) (*model.APIKey, error) {
	return nil, errors.New("the database is away")
}

// A key the hub cannot read after the connect closes the connection with 1013: a key check fails
// closed, and the agent dials again (B82).
func TestAnAgentWhoseKeyCannotBeCheckedIsToldToDialAgain(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: &scriptedRecords{generations: []int64{1}}, AgentKeys: unreadableKeys{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	connection := &recordedConnection{}

	key := uuid.New()
	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Session: uuid.New()}, connection)
	require.Error(t, err, "no welcome")
	require.Equal(t, protocol.CloseTryAgain, connection.closed())
	require.False(t, hub.Current(key, 1), "the closed connection is no connection")
}

// revokedKeys answers every key as revoked: the revocation landed after the connect's write.
type revokedKeys struct{}

func (revokedKeys) ByID(context.Context, uuid.UUID) (*model.APIKey, error) {
	return nil, model.ErrNotFound
}

// A revocation that commits between the connect's write and its registration is seen by the final
// read: the connection is closed with 4401 and removed before any welcome (B82).
func TestARevocationAfterTheConnectsWriteLeavesNoConnection(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: &scriptedRecords{generations: []int64{1}}, AgentKeys: revokedKeys{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	connection := &recordedConnection{}
	key := uuid.New()

	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Session: uuid.New()}, connection)
	require.ErrorIs(t, err, model.ErrNotFound)
	require.Equal(t, protocol.CloseUnauthorized, connection.closed())
	require.False(t, hub.Current(key, 1))
}

// blockedRecords hold the reconciliation's read until released and answer every connect.
type blockedRecords struct {
	scriptedRecords
	listing  chan struct{}
	released chan struct{}
}

func (*blockedRecords) Connect(context.Context, uuid.UUID, model.AgentConnection) (int64, error) {
	return 1, nil
}

func (r *blockedRecords) Stale(ctx context.Context, _ map[uuid.UUID]int64) ([]model.AgentGeneration, bool, error) {
	close(r.listing)
	select {
	case <-r.released:
	case <-ctx.Done():
	}
	return nil, false, nil
}

// A reconciliation waiting on the database holds no lock a connect of an agent needs (B82's 2 s
// welcome).
func TestAReconciliationDoesNotHoldBackAConnect(t *testing.T) {
	t.Parallel()
	records := &blockedRecords{listing: make(chan struct{}), released: make(chan struct{})}
	defer close(records.released)
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: resyncingFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = hub.Run(ctx) }()
	<-records.listing

	connecting, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	_, _, err = hub.Connect(connecting, uuid.New(), model.AgentConnection{Session: uuid.New()}, &recordedConnection{})
	require.NoError(t, err)
}

// pausingLeadership leads by the time a write returns, but its fence ended the write: a pause
// that resumed meanwhile.
type pausingLeadership struct{}

func (pausingLeadership) Available() error { return nil }
func (pausingLeadership) Epoch() int64     { return 1 }
func (pausingLeadership) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	fenced, cancel := context.WithCancelCause(ctx)
	cancel(leadership.ErrNotLeading)
	return fenced, func() { cancel(nil) }
}

// cancelledRecords fail every connect with its context's end.
type cancelledRecords struct{ scriptedRecords }

func (*cancelledRecords) Connect(ctx context.Context, _ uuid.UUID, _ model.AgentConnection) (int64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}

// A pause that ended the connect's write is a refusal as not the leader (4503), even when the
// server leads again by the time the write returns.
func TestAConnectAPauseEndedIsRefusedAsNotTheLeader(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: &cancelledRecords{}, AgentKeys: activeKeys{}, Leadership: pausingLeadership{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)

	_, _, err = hub.Connect(t.Context(), uuid.New(), model.AgentConnection{Session: uuid.New()}, &recordedConnection{})
	require.ErrorIs(t, err, leadership.ErrNotLeading)
}

// reconcilePass is one scripted outcome of the reconciliation.
type reconcilePass struct {
	more bool
	err  error
}

// passingRecords answers the reconciliation's passes a test scripts and records when each ran.
type passingRecords struct {
	scriptedRecords
	passes []reconcilePass
	ran    chan time.Time
}

func (r *passingRecords) Stale(context.Context, map[uuid.UUID]int64) ([]model.AgentGeneration, bool, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ran <- time.Now()
	if len(r.passes) == 0 {
		return nil, false, nil
	}
	next := r.passes[0]
	r.passes = r.passes[1:]
	return nil, next.more, next.err
}

// resyncingFeed resynchronises once, then delivers nothing until ctx ends.
type resyncingFeed struct{}

func (resyncingFeed) Run(ctx context.Context, _ func(livewire.Change), resync func()) error {
	resync()
	<-ctx.Done()
	return ctx.Err()
}

// A failed reconciliation is tried again after a backoff, a full pass at once, until a pass marks
// every stale row: no row stays connected until the next resynchronisation (B82).
func TestTheReconciliationRunsUntilAPassMarksEveryStaleRow(t *testing.T) {
	t.Parallel()
	records := &passingRecords{passes: []reconcilePass{{err: errors.New("the database is away")}, {more: true}, {}}, ran: make(chan time.Time, 8)}
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: resyncingFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- hub.Run(ctx) }()

	var ran []time.Time
	for range 3 {
		select {
		case at := <-records.ran:
			ran = append(ran, at)
		case <-time.After(10 * time.Second):
			require.FailNow(t, "a pass did not follow", "passes so far: %d", len(ran))
		}
	}
	require.GreaterOrEqual(t, ran[1].Sub(ran[0]), 900*time.Millisecond, "a failed pass backs off")
	select {
	case <-records.ran:
		require.FailNow(t, "a pass that marked every stale row is followed by none")
	case <-time.After(200 * time.Millisecond):
	}
	cancel()
	require.NoError(t, <-stopped)
}
