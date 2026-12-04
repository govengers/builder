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

func (*scriptedRecords) DisconnectAllBut(context.Context, map[uuid.UUID]int64) (int, bool, error) {
	return 0, false, nil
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

	_, _, err = hub.Connect(t.Context(), uuid.New(), model.AgentConnection{Session: uuid.New()}, connection)
	require.NoError(t, err)
	require.Equal(t, protocol.CloseTryAgain, connection.closed())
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

func (r *passingRecords) DisconnectAllBut(context.Context, map[uuid.UUID]int64) (int, bool, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.ran <- time.Now()
	if len(r.passes) == 0 {
		return 0, false, nil
	}
	next := r.passes[0]
	r.passes = r.passes[1:]
	if next.more {
		return 1000, true, next.err
	}
	return 0, false, next.err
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
