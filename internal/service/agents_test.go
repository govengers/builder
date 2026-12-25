package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// scriptedRecords answers the generations a test scripts, one per Connect.
type scriptedRecords struct {
	mutex       sync.Mutex
	generations []int64
	listed      []model.Agent
	// read runs between a List's read of the record and its answer.
	read func()
	// known are the agents the record expects; unknowable fails their read.
	known      []uuid.UUID
	unknowable error
	// drains are the generations Drain was asked to write; drainFails fails the next one.
	drains     []int64
	drainFails bool
}

// errRecordAway is the write of a generation scripted as 0.
var errRecordAway = errors.New("the record is away")

func (r *scriptedRecords) Connect(context.Context, uuid.UUID, model.AgentConnection) (int64, *time.Time, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	next := r.generations[0]
	r.generations = r.generations[1:]
	if next == 0 {
		return 0, nil, errRecordAway
	}
	return next, nil, nil
}

func (*scriptedRecords) Reconciled(context.Context, uuid.UUID, uuid.UUID, time.Time) error {
	return nil
}

func (*scriptedRecords) Forget(context.Context, uuid.UUID) (*model.Agent, error) {
	return nil, model.ErrNotFound
}

func (*scriptedRecords) Disconnect(context.Context, uuid.UUID, int64) error { return nil }

func (r *scriptedRecords) Drain(_ context.Context, _ uuid.UUID, generation int64) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.drains = append(r.drains, generation)
	if r.drainFails {
		r.drainFails = false
		return errRecordAway
	}
	return nil
}

// drained are the generations Drain was asked to write so far.
func (r *scriptedRecords) drained() []int64 {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return slices.Clone(r.drains)
}

func (*scriptedRecords) Stale(context.Context, map[uuid.UUID]int64) ([]model.AgentGeneration, bool, error) {
	return nil, false, nil
}

func (r *scriptedRecords) List(context.Context) ([]model.Agent, error) {
	listed := slices.Clone(r.listed)
	if r.read != nil {
		r.read()
	}
	return listed, nil
}

// Absent answers the known agents that are not among connected.
func (r *scriptedRecords) Absent(_ context.Context, connected []uuid.UUID) ([]uuid.UUID, error) {
	return slices.DeleteFunc(slices.Clone(r.known), func(key uuid.UUID) bool { return slices.Contains(connected, key) }), r.unknowable
}

// activeKeys answers every key as an active agent key.
type activeKeys struct{}

func (activeKeys) ByID(_ context.Context, id uuid.UUID) (*model.APIKey, error) {
	return &model.APIKey{ID: id, Role: model.RoleAgent}, nil
}

func (activeKeys) AllowsAssignment(context.Context, uuid.UUID, uuid.UUID) (bool, bool, error) {
	return false, false, nil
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
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
		Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	key := uuid.New()
	newer, older := &recordedConnection{}, &recordedConnection{}

	generation, _, err := hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, newer)
	require.NoError(t, err)
	require.Equal(t, int64(2), generation)
	hub.Disconnect(t.Context(), key, 2, service.DisconnectClosed)

	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, older)
	require.NoError(t, err)
	require.Equal(t, protocol.CloseReplaced, older.closed(), "generation 1 after generation 2 is closed")
	require.False(t, hub.Current(key, 1))
}

// The list of agents names each one's runtime from the hello of the session its record holds, also
// once it is gone; a hello whose write failed changes nothing, and an agent that never said hello
// to this server has none (B150).
func TestTheListOfAgentsNamesTheirRuntimes(t *testing.T) {
	t.Parallel()
	docker, cluster, silent := uuid.New(), uuid.New(), uuid.New()
	dockerSession, clusterSession := uuid.New(), uuid.New()
	records := &scriptedRecords{generations: []int64{1, 1, 0}, listed: []model.Agent{
		{KeyID: docker, Session: dockerSession}, {KeyID: cluster, Session: clusterSession}, {KeyID: silent, Session: uuid.New()},
	}}
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
		Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	runtimes := func() []string {
		agents, err := hub.List(t.Context())
		require.NoError(t, err)
		return []string{agents[0].Runtime, agents[1].Runtime, agents[2].Runtime}
	}

	_, _, err = hub.Connect(t.Context(), docker, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: dockerSession}, &recordedConnection{})
	require.NoError(t, err)
	_, _, err = hub.Connect(t.Context(), cluster, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: clusterSession, Runtime: model.RuntimeKubernetes}, &recordedConnection{})
	require.NoError(t, err)
	hub.Disconnect(t.Context(), cluster, 1, service.DisconnectClosed)
	require.Equal(t, []string{model.RuntimeDocker, model.RuntimeKubernetes, ""}, runtimes())

	_, _, err = hub.Connect(t.Context(), docker, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New(), Runtime: model.RuntimeKubernetes}, &recordedConnection{})
	require.ErrorIs(t, err, errRecordAway)
	require.Equal(t, []string{model.RuntimeDocker, model.RuntimeKubernetes, ""}, runtimes(), "the record still holds the Docker session")
}

// A replacement written while the list is read leaves the runtime of the session the list shows
// (B150).
func TestAListReadBeforeAReplacementKeepsItsRuntime(t *testing.T) {
	t.Parallel()
	key, session := uuid.New(), uuid.New()
	records := &scriptedRecords{generations: []int64{1, 2}, listed: []model.Agent{{KeyID: key, Session: session}}}
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
		Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: session}, &recordedConnection{})
	require.NoError(t, err)
	records.read = func() {
		_, _, err := hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New(), Runtime: model.RuntimeKubernetes}, &recordedConnection{})
		require.NoError(t, err)
	}

	agents, err := hub.List(t.Context())
	require.NoError(t, err)
	require.Equal(t, model.RuntimeDocker, agents[0].Runtime)
}

// unreadableKeys fails every read of a key.
type unreadableKeys struct{}

func (unreadableKeys) ByID(context.Context, uuid.UUID) (*model.APIKey, error) {
	return nil, errors.New("the database is away")
}

func (unreadableKeys) AllowsAssignment(context.Context, uuid.UUID, uuid.UUID) (bool, bool, error) {
	return false, false, nil
}

// A key the hub cannot read after the connect closes the connection with 1013: a key check fails
// closed, and the agent dials again (B82).
func TestAnAgentWhoseKeyCannotBeCheckedIsToldToDialAgain(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: &scriptedRecords{generations: []int64{1}}, AgentKeys: unreadableKeys{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	connection := &recordedConnection{}

	key := uuid.New()
	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, connection)
	require.Error(t, err, "no welcome")
	require.Equal(t, protocol.CloseTryAgain, connection.closed())
	require.False(t, hub.Current(key, 1), "the closed connection is no connection")
}

// revokedKeys answers every key as revoked: the revocation landed after the connect's write.
type revokedKeys struct{}

func (revokedKeys) ByID(context.Context, uuid.UUID) (*model.APIKey, error) {
	return nil, model.ErrNotFound
}

func (revokedKeys) AllowsAssignment(context.Context, uuid.UUID, uuid.UUID) (bool, bool, error) {
	return false, false, nil
}

// A revocation that commits between the connect's write and its registration is seen by the final
// read: the connection is closed with 4401 and removed before any welcome (B82).
func TestARevocationAfterTheConnectsWriteLeavesNoConnection(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: &scriptedRecords{generations: []int64{1}}, AgentKeys: revokedKeys{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	connection := &recordedConnection{}
	key := uuid.New()

	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, connection)
	require.ErrorIs(t, err, model.ErrNotFound)
	require.Equal(t, protocol.CloseUnauthorized, connection.closed())
	require.False(t, hub.Current(key, 1))
}

func (r *scriptedRecords) SetPulling(context.Context, uuid.UUID, int64, []string) error { return nil }

// blockedRecords hold the reconciliation's read until released and answer every connect.
type blockedRecords struct {
	scriptedRecords
	listing  chan struct{}
	released chan struct{}
}

func (*blockedRecords) Connect(context.Context, uuid.UUID, model.AgentConnection) (int64, *time.Time, error) {
	return 1, nil, nil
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
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: resyncingFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = hub.Run(ctx) }()
	testapplication.Receive(t, records.listing, testapplication.AwaitDeadline, "records.listing")

	connecting, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	_, _, err = hub.Connect(connecting, uuid.New(), model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, &recordedConnection{})
	require.NoError(t, err)
}

// pausingLeadership leads by the time a write returns, but its fence ended the write: a pause
// that resumed meanwhile.
type pausingLeadership struct{}

func (pausingLeadership) Available() error              { return nil }
func (pausingLeadership) Epoch() int64                  { return 1 }
func (pausingLeadership) Confirm(context.Context) error { return nil }
func (pausingLeadership) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	fenced, cancel := context.WithCancelCause(ctx)
	cancel(leadership.ErrNotLeading)
	return fenced, func() { cancel(nil) }
}

// switchedLeadership leads unless paused.
type switchedLeadership struct{ paused atomic.Bool }

func (l *switchedLeadership) Available() error {
	if l.paused.Load() {
		return leadership.ErrNotLeading
	}
	return nil
}
func (*switchedLeadership) Epoch() int64                  { return 1 }
func (*switchedLeadership) Confirm(context.Context) error { return nil }
func (*switchedLeadership) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(ctx)
}

// cancelledRecords fail every connect with its context's end.
type cancelledRecords struct{ scriptedRecords }

func (*cancelledRecords) Connect(ctx context.Context, _ uuid.UUID, _ model.AgentConnection) (int64, *time.Time, error) {
	<-ctx.Done()
	return 0, nil, ctx.Err()
}

// A pause that ended the connect's write is a refusal as not the leader (4503), even when the
// server leads again by the time the write returns.
func TestAConnectAPauseEndedIsRefusedAsNotTheLeader(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: &cancelledRecords{}, AgentKeys: activeKeys{}, Leadership: pausingLeadership{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)

	_, _, err = hub.Connect(t.Context(), uuid.New(), model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, &recordedConnection{})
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
	synctest.Test(t, func(t *testing.T) {
		records := &passingRecords{passes: []reconcilePass{{err: errors.New("the database is away")}, {more: true}, {}}, ran: make(chan time.Time, 8)}
		hub, err := service.NewAgentHub(&service.AgentHubOptions{
			PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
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
		case <-time.After(time.Hour): // the bubble's: a pass still to come has run by then
		}
		cancel()
		require.NoError(t, testapplication.Receive(t, stopped, testapplication.AwaitDeadline, "stopped"))
	})
}

// revocableKeys answer an active agent key until revoke.
type revocableKeys struct{ revoked atomic.Bool }

func (k *revocableKeys) ByID(_ context.Context, id uuid.UUID) (*model.APIKey, error) {
	if k.revoked.Load() {
		return nil, model.ErrNotFound
	}
	return &model.APIKey{ID: id, Role: model.RoleAgent}, nil
}

func (*revocableKeys) AllowsAssignment(context.Context, uuid.UUID, uuid.UUID) (bool, bool, error) {
	return false, false, nil
}

// changingFeed resynchronises once, then delivers the changes a test sends.
type changingFeed struct{ changes chan livewire.Change }

func (f changingFeed) Run(ctx context.Context, onChange func(livewire.Change), resync func()) error {
	resync()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case change := <-f.changes:
			onChange(change)
		}
	}
}

// A revocation is not queued behind a reconciliation: a reconciliation stalled on the database
// does not delay the revoked agent's 4401 (B82).
func TestARevocationDoesNotWaitForAReconciliation(t *testing.T) {
	t.Parallel()
	records := &blockedRecords{listing: make(chan struct{}), released: make(chan struct{})}
	defer close(records.released)
	keys := &revocableKeys{}
	feed := changingFeed{changes: make(chan livewire.Change, 1)}
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: records, AgentKeys: keys, ChangeFeed: feed,
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	key, connection := uuid.New(), &recordedConnection{}
	_, _, err = hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, connection)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = hub.Run(ctx) }()
	testapplication.Receive(t, records.listing, testapplication.AwaitDeadline, "records.listing") // the reconciliation waits on the database

	keys.revoked.Store(true)
	feed.changes <- livewire.Change{Table: "api_keys", ID: key.String()}
	require.Eventually(t, func() bool { return connection.closed() == protocol.CloseUnauthorized }, 5*time.Second, 10*time.Millisecond)
}

// leadingAgain does not lead at its first check and leads from then on: a resume in the middle
// of a key check.
type leadingAgain struct{ checked atomic.Int32 }

func (l *leadingAgain) Available() error {
	if l.checked.Add(1) == 1 {
		return leadership.ErrNotLeading
	}
	return nil
}
func (*leadingAgain) Epoch() int64                  { return 1 }
func (*leadingAgain) Confirm(context.Context) error { return nil }
func (*leadingAgain) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(ctx)
}

// A final key read that failed while the server did not lead refuses the dial with 4503, even
// when the server leads again a moment later.
func TestAKeyReadThatFailedInAPauseRefusesTheDialAsNotTheLeader(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: &scriptedRecords{generations: []int64{1}}, AgentKeys: unreadableKeys{}, Leadership: &leadingAgain{},
		ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	connection := &recordedConnection{}

	_, _, err = hub.Connect(t.Context(), uuid.New(), model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, connection)
	require.ErrorIs(t, err, leadership.ErrNotLeading)
	require.Equal(t, protocol.CloseNotLeader, connection.closed())
}

// flakyKeys fail a key's read first, then answer it revoked.
type flakyKeys struct{ reads atomic.Int32 }

func (k *flakyKeys) ByID(context.Context, uuid.UUID) (*model.APIKey, error) {
	if k.reads.Add(1) == 1 {
		return nil, errors.New("the database is away")
	}
	return nil, model.ErrNotFound
}

func (*flakyKeys) AllowsAssignment(context.Context, uuid.UUID, uuid.UUID) (bool, bool, error) {
	return false, false, nil
}

// revocations is an observer that owns the runs of one agent and records its revocations.
type revocations struct {
	owner   uuid.UUID
	revoked chan uuid.UUID
}

func (*revocations) Connected(context.Context, uuid.UUID, int64, model.AgentConnection, service.AgentConnection) (service.AgentWelcome, error) {
	return service.AgentWelcome{}, nil
}
func (*revocations) Received(uuid.UUID, int64, string, []byte) error { return nil }
func (*revocations) ReceivedLog(uuid.UUID, int64, []byte) error      { return nil }
func (*revocations) Disconnected(uuid.UUID, int64)                   {}
func (*revocations) PoolChanged()                                    {}
func (*revocations) Leading()                                        {}
func (r *revocations) Revoked(key uuid.UUID)                         { r.revoked <- key }
func (r *revocations) Owners() []uuid.UUID                           { return []uuid.UUID{r.owner} }

// A key check that failed is checked again: the revocation of an agent without a connection is
// not lost to a failed read (B82).
func TestAFailedKeyCheckIsCheckedAgain(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
		AgentRecords: &scriptedRecords{}, AgentKeys: &flakyKeys{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	observer := &revocations{owner: uuid.New(), revoked: make(chan uuid.UUID, 1)}
	hub.SetObserver(observer)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = hub.Run(ctx) }()

	hub.Check(observer.owner)
	select {
	case key := <-observer.revoked:
		require.Equal(t, observer.owner, key)
	case <-time.After(10 * time.Second):
		t.Fatal("the failed check was not checked again")
	}
}

// noProjects are a record without projects: the pool has no targets.
type noProjects struct{}

func (noProjects) ImagesEachPageWithin(context.Context, repository.PageBound) ([]model.ProjectImage, error) {
	return nil, nil
}

// anyPolicy is a hub's policy of a test that answers nothing from the record.
func anyPolicy(model.AgentConnection) string { return "sha256:test" }

// A hub without the policy of its agents' runs is refused: no agent run would record one, and the
// record would answer none under the agents, silently (B74, B83).
func TestAHubNeedsItsAgentsPolicy(t *testing.T) {
	t.Parallel()
	options := service.AgentHubOptions{
		PoolProjects: noProjects{}, AgentRecords: &scriptedRecords{}, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
	}
	_, err := service.NewAgentHub(&options)
	require.ErrorContains(t, err, "ExecutionPolicy")
	options.ExecutionPolicy = anyPolicy
	_, err = service.NewAgentHub(&options)
	require.NoError(t, err)
}

// The gauges of the absent agents count the known ones without a connection and say for how long
// the longest of them has been without one, and give no sample, not a 0, when the record cannot
// say which are known. A standby's are 0.
func TestTheAbsentAgentsAreTheKnownOnesWithoutAConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		first, second := uuid.New(), uuid.New()
		records := &scriptedRecords{generations: []int64{1, 2, 3}, known: []uuid.UUID{first, second}}
		registry, leadership := prometheus.NewRegistry(), &switchedLeadership{}
		absence, err := service.NewAgentAbsence(registry, "builder")
		require.NoError(t, err)
		gauges := func() []float64 {
			families, err := registry.Gather()
			require.NoError(t, err)
			values := []float64{}
			for _, family := range families {
				if strings.HasPrefix(family.GetName(), "builder_agents_absent") {
					values = append(values, family.GetMetric()[0].GetGauge().GetValue())
				}
			}
			return values
		}
		require.Equal(t, []float64{0, 0}, gauges(), "no hub yet: a standby")

		hub, err := service.NewAgentHub(&service.AgentHubOptions{
			PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy, Absence: absence, Leadership: leadership,
			AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
			Grace: time.Minute, Registerer: prometheus.NewRegistry(), Namespace: "builder",
		})
		require.NoError(t, err)
		connect := func(key uuid.UUID) int64 {
			generation, _, err := hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, &recordedConnection{})
			require.NoError(t, err)
			return generation
		}
		require.Equal(t, []float64{2, 0}, gauges(), "missed from now on")
		time.Sleep(time.Minute)
		require.Equal(t, []float64{2, 60}, gauges())
		one := connect(first)
		require.Equal(t, []float64{1, 60}, gauges())
		connect(second)
		require.Equal(t, []float64{0, 0}, gauges())

		// one after the other: each counts from its own connection's end, never their sum
		hub.Disconnect(t.Context(), first, one, service.DisconnectClosed)
		time.Sleep(6 * time.Minute)
		require.Equal(t, []float64{1, 360}, gauges())
		hub.Disconnect(t.Context(), second, 2, service.DisconnectClosed)
		connect(first)
		time.Sleep(6 * time.Minute)
		require.Equal(t, []float64{1, 360}, gauges())

		// a pause of the leadership: 0 while it lasts, and its time counts once the leader is back
		leadership.paused.Store(true)
		require.Equal(t, []float64{0, 0}, gauges())
		time.Sleep(time.Minute)
		leadership.paused.Store(false)
		require.Equal(t, []float64{1, 420}, gauges())

		records.unknowable = errors.New("the database is away")
		require.Empty(t, gauges())
	})
}

// A draining connection's capacity is written off the socket's reader, once; a write that failed is
// tried again.
func TestADrainingAgentsCapacityIsRecordedOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		records := &scriptedRecords{generations: []int64{3}, drainFails: true}
		hub, err := service.NewAgentHub(&service.AgentHubOptions{
			PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
			AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
			Grace: time.Minute, Registerer: prometheus.NewRegistry(),
		})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		ran := make(chan error, 1)
		go func() { ran <- hub.Run(ctx) }()
		key := uuid.New()
		generation, _, err := hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New(), Capacity: 2}, &recordedConnection{})
		require.NoError(t, err)
		report := func(generation int64, draining bool) {
			data, err := json.Marshal(protocol.CapacityReport{Type: protocol.TypeCapacity, Occupied: []uuid.UUID{}, Draining: draining})
			require.NoError(t, err)
			require.NoError(t, hub.Receive(key, generation, protocol.TypeCapacity, data))
		}
		report(generation, false)
		report(generation-1, true) // a replaced connection's
		synctest.Wait()
		require.Empty(t, records.drained())
		report(generation, true)
		report(generation, true)
		synctest.Wait()
		require.Equal(t, []int64{3}, records.drained(), "the write that fails")
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, []int64{3, 3}, records.drained(), "and the one that holds")
		cancel()
		require.NoError(t, <-ran)
	})
}

// The room of an agent is that of its current connection, told as a change when the hello or a
// report changes it: a replaced connection's word changes nothing, a record of another connection
// has none, and the agents without room are counted.
func TestAnAgentsRoomIsItsCurrentConnections(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		key := uuid.New()
		records := &scriptedRecords{generations: []int64{3}, listed: []model.Agent{{KeyID: key, Generation: 3}}}
		registry := prometheus.NewRegistry()
		hub, err := service.NewAgentHub(&service.AgentHubOptions{
			PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
			AgentRecords: records, AgentKeys: activeKeys{}, ChangeFeed: quietFeed{}, Emitter: &testapplication.Events{},
			Grace: time.Minute, Registerer: registry, Namespace: "builder",
		})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		var changes []string
		ran := make(chan error, 1)
		go func() {
			ran <- hub.Feed(quietFeed{}).Run(ctx, func(change livewire.Change) { changes = append(changes, change.Table) }, func() {})
		}()
		expect := func(noRoom bool, told int, why string) {
			t.Helper()
			synctest.Wait()
			agents, err := hub.List(t.Context())
			require.NoError(t, err)
			require.Equal(t, noRoom, agents[0].NoRoom, why)
			require.Len(t, changes, told, why)
		}
		report := func(generation int64, noRoom bool) {
			data, err := json.Marshal(protocol.CapacityReport{Type: protocol.TypeCapacity, Occupied: []uuid.UUID{}, NoRoom: noRoom})
			require.NoError(t, err)
			require.NoError(t, hub.Receive(key, generation, protocol.TypeCapacity, data))
		}
		expect(false, 0, "not connected")

		generation, _, err := hub.Connect(t.Context(), key, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New(), Capacity: 2, NoRoom: true}, &recordedConnection{})
		require.NoError(t, err)
		expect(true, 1, "the hello says it")
		report(generation, true)
		report(generation-1, false)
		expect(true, 1, "nothing new, and a replaced connection's")
		require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
# HELP builder_agents_no_room Connected agents that offer no slot for lack of free space.
# TYPE builder_agents_no_room gauge
builder_agents_no_room 1
`), "builder_agents_no_room"))
		records.listed[0].Generation = 4
		expect(false, 1, "the record is a newer connection's already")
		records.listed[0].Generation = 3
		report(generation, false)
		expect(false, 2, "room again")
		require.Equal(t, []string{service.AgentRoomsTable, service.AgentRoomsTable}, changes)
		cancel()
		require.ErrorIs(t, <-ran, context.Canceled)
	})
}

// reboundKeys are keys bound anew between the hub's two reads of them.
type reboundKeys struct{ reads atomic.Int64 }

func (k *reboundKeys) ByID(_ context.Context, id uuid.UUID) (*model.APIKey, error) {
	key := &model.APIKey{ID: id, Role: model.RoleAgent}
	if k.reads.Add(1) > 1 {
		key.Projects = model.KeyProjects{"builder"}
	}
	return key, nil
}

func (*reboundKeys) AllowsAssignment(context.Context, uuid.UUID, uuid.UUID) (bool, bool, error) {
	return false, false, nil
}

// A key bound anew after the admission read it closes the connection for a new hello, before any
// welcome (B175).
func TestAKeyBoundAnewDuringTheAdmissionIsReadAgain(t *testing.T) {
	t.Parallel()
	hub, err := service.NewAgentHub(&service.AgentHubOptions{
		AgentRecords: &scriptedRecords{generations: []int64{1}}, AgentKeys: &reboundKeys{}, ChangeFeed: quietFeed{},
		Emitter: &testapplication.Events{}, Grace: time.Minute, Registerer: prometheus.NewRegistry(),
		PoolProjects: noProjects{}, ExecutionPolicy: anyPolicy,
	})
	require.NoError(t, err)
	connection := &recordedConnection{}

	_, _, err = hub.Connect(t.Context(), uuid.New(), model.AgentConnection{Session: uuid.New()}, connection)

	require.Error(t, err, "no welcome")
	require.Equal(t, protocol.CloseTryAgain, connection.code)
}
