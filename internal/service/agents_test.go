package service_test

import (
	"context"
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

func (*scriptedRecords) DisconnectAllBut(context.Context, map[uuid.UUID]int64) (int, error) {
	return 0, nil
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
