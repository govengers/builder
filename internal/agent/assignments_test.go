package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// fakeExecutions are Executions of executor whose leftovers removeLeftovers removes (none when
// nil); the runtime's events change nothing.
type fakeExecutions struct {
	runs.Executor
	removeLeftovers func(ctx context.Context) error
	proof           error
	sweep           func(held func(uuid.UUID) bool) // the orphan logs' sweep, if set
	unpinStale      func(held func(runs.Pair) bool) // the stale pins' removal, if set
	unpinStaleError error                           // what it answers
	malformedPins   []string                        // and the pins it kept as malformed
	useCaches       func() error                    // the start's decision of the caches, if set
	saveCaches      func(ctx context.Context)       // told when the stop saves them, if set
	removeSetAside  func()                          // told when the set-aside caches are removed, if set
}

func (fakeExecutions) LogBytes(runs.Pair) int64 { return 0 }

func (fakeExecutions) Settled(runs.Pair) {}

func (f fakeExecutions) RemoveLeftovers(ctx context.Context) error {
	if f.removeLeftovers == nil {
		return nil
	}
	return f.removeLeftovers(ctx)
}

func (f fakeExecutions) Prove(context.Context) error { return f.proof }

func (f fakeExecutions) UseCaches(context.Context) (execute.CachesStart, error) {
	if f.useCaches != nil {
		return execute.CachesStart{}, f.useCaches()
	}
	return execute.CachesStart{}, nil
}

func (f fakeExecutions) RemoveSetAsideCaches(context.Context) error {
	if f.removeSetAside != nil {
		f.removeSetAside()
	}
	return nil
}

func (f fakeExecutions) SaveCaches(ctx context.Context) error {
	if f.saveCaches != nil {
		f.saveCaches(ctx)
	}
	return nil
}

func (f fakeExecutions) UnpinStale(_ context.Context, held func(runs.Pair) bool) ([]string, error) {
	if f.unpinStale != nil {
		f.unpinStale(held)
	}
	return f.malformedPins, f.unpinStaleError
}

func (f fakeExecutions) RemoveOrphanLogs(held func(uuid.UUID) bool) error {
	if f.sweep != nil {
		f.sweep(held)
	}
	return nil
}

func (fakeExecutions) RemoveInterrupted(context.Context) error { return nil }

func (fakeExecutions) Unused(context.Context, bool) (execute.Unused, error) {
	return execute.Unused{}, nil
}

func (fakeExecutions) Background(context.Context) error { return nil }

func (fakeExecutions) ContainerDied(string) {}

func (fakeExecutions) ContainerOOM(string) {}

func (fakeExecutions) Resync(context.Context) {}

// fakeExecutionsOf is HostOptions.Executions answering fakeExecutions.
func fakeExecutionsOf(executor runs.Executor, removeLeftovers func(ctx context.Context) error) func(context.Context, agent.Identity, containers.Runtime) (agent.Executions, error) {
	return func(context.Context, agent.Identity, containers.Runtime) (agent.Executions, error) {
		return fakeExecutions{Executor: executor, removeLeftovers: removeLeftovers}, nil
	}
}

// greenRuns is an Executor whose executions end green at once.
type greenRuns struct{}

func (greenRuns) Execute(_ context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	started(time.Now())
	exit := 0
	return runs.Execution{
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, Digest: "sha256:" + string(make64('a')), Stages: json.RawMessage(`{}`),
		Release: func(context.Context) (runs.Release, error) {
			return runs.Release{Sandbox: "sandbox-" + assign.Assignment.String()}, nil
		},
	}
}

func make64(char byte) []byte {
	digest := make([]byte, 64)
	for index := range digest {
		digest[index] = char
	}
	return digest
}

// memoryStore is a runs.Store in memory, shared across an agent's restarts in a test.
type memoryStore struct {
	mutex    sync.Mutex
	outcomes map[runs.Pair]protocol.Held
	results  map[runs.Pair]protocol.UnitResults
	released map[runs.Pair]protocol.Released
}

func newMemoryStore() *memoryStore {
	return &memoryStore{outcomes: map[runs.Pair]protocol.Held{}, results: map[runs.Pair]protocol.UnitResults{}, released: map[runs.Pair]protocol.Released{}}
}

func (s *memoryStore) WriteOutcome(held protocol.Held) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.outcomes[runs.Pair{Assignment: held.Assignment, Fence: held.Fence}] = held
	return nil
}

func (s *memoryStore) RemoveOutcome(key runs.Pair) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.outcomes, key)
	delete(s.results, key)
	return nil
}

func (s *memoryStore) WriteUnitResults(results protocol.UnitResults) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.results[runs.Pair{Assignment: results.Assignment, Fence: results.Fence}] = results
	return nil
}

func (s *memoryStore) UnitResults(key runs.Pair) (protocol.UnitResults, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	results, found := s.results[key]
	if !found {
		return protocol.UnitResults{}, os.ErrNotExist
	}
	return results, nil
}

func (s *memoryStore) Outcomes() ([]protocol.Held, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var outcomes []protocol.Held
	for _, held := range s.outcomes {
		outcomes = append(outcomes, held)
	}
	return outcomes, nil
}

func (s *memoryStore) WriteReleased(released protocol.Released) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.released[runs.Pair{Assignment: released.Assignment, Fence: released.Fence}] = released
	return nil
}

func (s *memoryStore) RemoveReleased(key runs.Pair) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.released, key)
	return nil
}

func (s *memoryStore) Releases() ([]protocol.Released, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var releases []protocol.Released
	for _, released := range s.released {
		releases = append(releases, released)
	}
	return releases, nil
}

func (s *memoryStore) empty() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.outcomes) == 0 && len(s.released) == 0
}

// onAgents is a test application that dispatches its runs to agents (EXECUTION=agent) with a
// quick rhythm of the agents' socket.
func onAgents(t *testing.T) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, AgentRhythm: controller.AgentRhythm{HelloTimeout: 2 * time.Second, IdleTimeout: 2 * time.Second, PingInterval: 200 * time.Millisecond},
	})
}

// project creates the project builder and seeds its repository with a commit.
func project(t *testing.T, application *testapplication.Application) string {
	t.Helper()
	created, err := application.Client(t, testapplication.AdminKey).CreateProject(t.Context(), api.CreateProjectRequest{
		Name: "builder", Image: "example.com/sandbox:1",
		Recipes: []api.Recipe{{Name: "check", Command: []string{"just", "check"}, TimeoutSeconds: 600, Kind: api.RecipeKindCheck}},
	}, nil)
	require.NoError(t, err)
	require.NoError(t, application.Execution.Remote.Ensure(t.Context(), created.ID))
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	commit := caller.Snapshot()
	caller.Git("push", "--quiet", application.Execution.Remote.Path(created.ID), commit+":refs/bases/seed")
	return commit
}

// requestRef requests a run of commit, answered once its intake queued it.
func requestRef(t *testing.T, application *testapplication.Application, commit string) uuid.UUID {
	t.Helper()
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check", Ref: &commit}, nil)
	require.NoError(t, err)
	return application.AwaitIntake(t, requested.ID).ID
}

// awaitRun waits until done says the run is as the test wants it.
func awaitRun(t *testing.T, application *testapplication.Application, id uuid.UUID, done func(model.Run) bool) model.Run {
	t.Helper()
	var current *model.Run
	require.Eventually(t, func() bool {
		var err error
		current, err = application.Runs.ByID(t.Context(), id)
		require.NoError(t, err)
		return done(*current)
	}, liveness, 10*time.Millisecond)
	return *current
}

// hosted runs a Host as session until the test ends, with greenRuns and store.
func hosted(t *testing.T, application *testapplication.Application, key string, session uuid.UUID, store runs.Store) {
	t.Helper()
	hostedAs(t, application, key, hosting{session: session, store: store})
}

// hosting is how a test's Host runs: its session, its store, its removal of an earlier process's
// leftovers (none when nil) and where it keeps the welcomes' bounds of a workspace (its own when
// nil).
type hosting struct {
	// images, when set, is where the agent lists what it pulls: it then pulls.
	images          string
	runtime         string // the runtime's socket, runtimeAnswering's if empty
	session         uuid.UUID
	store           runs.Store
	removeLeftovers func(context.Context) error
	bounds          *checkout.Bounds
	executor        runs.Executor // greenRuns when nil
	poolRhythm      time.Duration // the pool's rhythm, the agent's own when zero
}

// hostedAs runs a Host as hosts says until the test ends, with greenRuns.
func hostedAs(t *testing.T, application *testapplication.Application, key string, hosts hosting) {
	t.Helper()
	cancel, ended := startHost(t, application, key, hosts)
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-ended)
	})
}

// startHost starts a Host as hosts says; cancel stops it and ended answers its Start.
func startHost(t *testing.T, application *testapplication.Application, key string, hosts hosting) (cancel func(), ended <-chan error) {
	t.Helper()
	runtimeSocket := hosts.runtime
	if runtimeSocket == "" {
		runtimeSocket, _ = runtimeAnswering(t)
	}
	bounds := hosts.bounds
	if bounds == nil {
		bounds = &checkout.Bounds{}
	}
	var executor runs.Executor = greenRuns{}
	if hosts.executor != nil {
		executor = hosts.executor
	}
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: bounds,
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(executor, hosts.removeLeftovers), Store: hosts.store,
		PoolRhythm: hosts.poolRhythm, AgentDirectory: hosts.images,
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	agent.RoomForImages(host)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	result := make(chan error, 1)
	go func() { result <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: hosts.session}) }()
	return stop, result
}

// The agent takes a run the leader assigns, runs it and reports its verdict, which the record
// writes; the leader's settled ends what the agent keeps (B83, B84, B86). It keeps the bounds of a
// workspace the welcome named for its checkouts (B82).
func TestTheAgentRunsAnAssignmentToItsVerdict(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	store := newMemoryStore()
	bounds := &checkout.Bounds{}
	hostedAs(t, application, key, hosting{session: uuid.New(), store: store, bounds: bounds})
	run := requestRef(t, application, commit)
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Eventually(t, store.empty, liveness, 10*time.Millisecond, "settled: the outcome and the release go")
	welcomed, known := bounds.Get()
	require.True(t, known, "the welcome named the bounds")
	require.Equal(t, model.TreeBounds{MaximumFiles: 10000, MaximumBytes: testapplication.MaximumPackBytes}, welcomed)
}

// assignedTo dials a fake agent of session, takes one assignment of a run of commit and leaves
// without a word, as a process that died does.
func assignedTo(t *testing.T, application *testapplication.Application, key, commit string, session uuid.UUID) protocol.Assign {
	t.Helper()
	fake := application.DialAgent(t, testapplication.AgentDial{Key: key})
	hello := testapplication.NewHello()
	hello.Session = session
	fake.Hello(hello)
	fake.Capacity(2, 1, 0)
	requestRef(t, application, commit)
	var assign protocol.Assign
	fake.Read(protocol.TypeAssign, &assign)
	require.NoError(t, fake.Connection.Close())
	require.Eventually(t, func() bool { // the record shows the disconnect after the hub ended the connection
		listed, err := application.Agents.List(t.Context())
		require.NoError(t, err)
		return listed[0].DisconnectedAt != nil
	}, liveness, 10*time.Millisecond)
	return assign
}

// An outcome an agent decided and kept before it died is held in the restarted agent's hello and
// recorded by the leader (B86).
func TestAKeptOutcomeOutlastsTheAgentsRestart(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	assign := assignedTo(t, application, key, commit, uuid.New())
	store := newMemoryStore()
	exit := 0
	require.NoError(t, store.WriteOutcome(protocol.Held{
		Assignment: assign.Assignment, Fence: assign.Fence, Outcome: &protocol.Outcome{Verdict: "green", ExitCode: &exit},
		Digest: "sha256:" + string(make64('b')), Stages: json.RawMessage(`{}`),
	}))
	hosted(t, application, key, uuid.New(), store) // the restarted process: another session
	finished := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict, "the kept outcome, not the agent restarted")
	require.Eventually(t, store.empty, liveness, 10*time.Millisecond, "settled: the kept outcome goes")
}

// The hello of a session an admin forgot is answered with settled for what it holds: the agent
// lets go of the kept outcome, which the leader does not record (B85).
func TestAForgottenSessionLetsGoOfWhatItHolds(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	session := uuid.New()
	assign := assignedTo(t, application, key, commit, session)
	_, err := application.Client(t, testapplication.AdminKey).ForgetAgent(t.Context(), apiclient.ForgetAgentParameters{ID: keyID}, nil)
	require.NoError(t, err)
	store := newMemoryStore()
	exit := 0
	require.NoError(t, store.WriteOutcome(protocol.Held{Assignment: assign.Assignment, Fence: assign.Fence, Outcome: &protocol.Outcome{Verdict: "green", ExitCode: &exit}}))
	hosted(t, application, key, session, store) // the stopped process wakes up: the same session
	ended := awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.SummaryLostAgent, ended.Summary)
	require.Eventually(t, store.empty, liveness, 10*time.Millisecond, "settled: the agent lets go of it")
}

// blockingRuns is an Executor whose executions run until their context ends.
type blockingRuns struct{ started chan uuid.UUID }

func (b blockingRuns) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	started(time.Now())
	b.started <- assign.Assignment
	<-ctx.Done()
	return runs.Execution{
		Outcome: protocol.Outcome{Verdict: "errored", Summary: "stopped"},
		Release: func(context.Context) (runs.Release, error) { return runs.Release{Sandbox: "sandbox"}, nil },
	}
}

// The agent's stop reports its running runs errored "the agent stopped" while its socket still
// delivers, then closes (B86).
func TestTheAgentsStopFinishesItsRunsErrored(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	runtimeSocket, _ := runtimeAnswering(t)
	executor := blockingRuns{started: make(chan uuid.UUID, 1)}
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(executor, nil), Store: newMemoryStore(),
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	run := requestRef(t, application, commit)
	require.Equal(t, run, <-executor.started)
	cancel()
	require.NoError(t, <-ended, "a stop is no failure")
	stopped := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictErrored, stopped.Verdict)
	require.Equal(t, runs.SummaryAgentStopped, stopped.Summary)
}

// No assignment reaches the agent before its removal of an earlier process's leftovers ended: it
// reports no free slot meanwhile, also while a removal fails and is tried again (B86).
func TestNoAssignmentPreparesBeforeTheLeftoversAreGone(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	removing, done := make(chan struct{}, 16), make(chan struct{})
	var calls atomic.Int32
	hostedAs(t, application, key, hosting{session: uuid.New(), store: newMemoryStore(), removeLeftovers: func(ctx context.Context) error {
		removing <- struct{}{}
		if calls.Add(1) == 1 {
			return errors.New("the network is still in use")
		}
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	<-removing
	<-removing // the second try, after the first failed
	run := requestRef(t, application, commit)
	time.Sleep(500 * time.Millisecond) //nolint:forbidigo // nothing happens is what the test shows
	current, err := application.Runs.ByID(t.Context(), run)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, current.State, "no free slot while the leftovers go")

	close(done)
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
}

// A panic in the removal of an earlier process's leftovers ends the agent's start with an error,
// not the process (CON-001).
func TestAPanickingCleanupEndsTheStartWithAnError(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	cancel, ended := startHost(t, application, key, hosting{session: uuid.New(), store: newMemoryStore(), removeLeftovers: func(context.Context) error {
		panic("the runtime answered nonsense")
	}})
	defer cancel()
	select {
	case err := <-ended:
		require.ErrorContains(t, err, "panicked: the runtime answered nonsense")
	case <-time.After(liveness):
		t.Fatal("the start went on after its cleanup panicked")
	}
}

// The agent's start returns only once its cleanup ended: the data directory's lock and the
// runtime's client outlive every removal (B82, LAY-003).
func TestTheStartOutlivesItsCleanup(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	removing := make(chan struct{})
	var cleanupEnded atomic.Bool
	cancel, ended := startHost(t, application, key, hosting{session: uuid.New(), store: newMemoryStore(), removeLeftovers: func(ctx context.Context) error {
		close(removing)
		<-ctx.Done()
		time.Sleep(200 * time.Millisecond) //nolint:forbidigo // a removal that takes its time to end
		cleanupEnded.Store(true)
		return ctx.Err()
	}})
	<-removing
	cancel()
	require.NoError(t, <-ended)
	require.True(t, cleanupEnded.Load(), "Start returned before its cleanup ended")
}

// unreadableStore is a store whose kept outcomes cannot be read.
type unreadableStore struct{ *memoryStore }

func (unreadableStore) Outcomes() ([]protocol.Held, error) {
	return nil, errors.New("the disk is gone")
}

// A start whose kept outcomes cannot be read ends with that error and leaves no worker of its
// state machine behind (goleak at the package's end).
func TestAnUnreadableStoreEndsTheStartWithoutALeak(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	cancel, ended := startHost(t, application, key, hosting{session: uuid.New(), store: unreadableStore{newMemoryStore()}})
	defer cancel()
	require.ErrorContains(t, <-ended, "the disk is gone")
}

// leaderFake is a leader of one connection: it welcomes the agent, assigns run, settles every
// finished if settles says so, and records the agent's frames until the connection ends.
type leaderFake struct {
	server *httptest.Server
	mutex  sync.Mutex
	frames []json.RawMessage
	closed chan struct{}
	// targets are the welcome's pool targets; set before the agent dials.
	targets []protocol.PoolTarget
	// silentClose makes the leader never answer the agent's close; set before the agent dials.
	silentClose atomic.Bool
}

func newLeaderFake(t *testing.T, run uuid.UUID, settles bool, after ...any) *leaderFake {
	t.Helper()
	fake := &leaderFake{closed: make(chan struct{})}
	var once sync.Once
	upgrader := websocket.Upgrader{Subprotocols: []string{protocol.Subprotocol}}
	fake.server = httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		conn, err := upgrader.Upgrade(writer, request, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		first := false
		once.Do(func() { first = true })
		if !first {
			return // one connection: a redial after the stop finds none
		}
		defer close(fake.closed)
		if fake.silentClose.Load() {
			hold := make(chan struct{})
			t.Cleanup(func() { close(hold) })
			conn.SetCloseHandler(func(int, string) error { <-hold; return nil })
		}
		_, hello, err := conn.ReadMessage()
		if err != nil {
			return
		}
		fake.mutex.Lock()
		fake.frames = append(fake.frames, hello)
		fake.mutex.Unlock()
		_ = conn.WriteJSON(protocol.Welcome{Type: protocol.TypeWelcome, Epoch: 1, Generation: 1, GraceSeconds: 75, PoolGeneration: 1, PoolTargets: fake.targets})
		_ = conn.WriteJSON(protocol.Assign{Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: run, Fence: 1, Seq: 1, Project: uuid.New(), Command: []string{"true"}})
		for _, frame := range after {
			_ = conn.WriteJSON(frame)
		}
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			fake.mutex.Lock()
			fake.frames = append(fake.frames, data)
			fake.mutex.Unlock()
			if frameType, _ := protocol.TypeOf(data); settles && frameType == protocol.TypeFinished {
				_ = conn.WriteJSON(protocol.Settled{Type: protocol.TypeSettled, Assignment: run, Fence: 1, State: "finished"})
			}
		}
	}))
	t.Cleanup(fake.server.Close)
	return fake
}

// received are the agent's frames the leader read, decoded as their types say.
func (f *leaderFake) received(t *testing.T) []any {
	t.Helper()
	f.mutex.Lock()
	defer f.mutex.Unlock()
	var frames []any
	for _, data := range f.frames {
		frameType, err := protocol.TypeOf(data)
		require.NoError(t, err)
		switch frameType {
		case protocol.TypeReleased:
			var released protocol.Released
			require.NoError(t, json.Unmarshal(data, &released))
			frames = append(frames, released)
		case protocol.TypeCapacity:
			var capacity protocol.CapacityReport
			require.NoError(t, json.Unmarshal(data, &capacity))
			frames = append(frames, capacity)
		case protocol.TypeFinished:
			var finished protocol.Finished
			require.NoError(t, json.Unmarshal(data, &finished))
			frames = append(frames, finished)
		}
	}
	return frames
}

// The agent's stop writes its run's released and its last capacity, with no slot occupied, before
// its socket closes: the leader's view of its slots is right without a restart (B84, B86); also
// when the leader never settles the verdict and the stop runs to its bound.
func TestTheStopsLastFramesReachTheLeader(t *testing.T) {
	t.Parallel()
	for name, settles := range map[string]bool{"settled": true, "never settled": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stopsLastFramesReachTheLeader(t, settles)
		})
	}
}

func stopsLastFramesReachTheLeader(t *testing.T, settles bool) {
	t.Helper()
	run := uuid.New()
	leader := newLeaderFake(t, run, settles)
	runtimeSocket, _ := runtimeAnswering(t)
	executor := blockingRuns{started: make(chan uuid.UUID, 1)}
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       leader.server.URL, Key: "a key", Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(executor, nil), Store: newMemoryStore(), StopBound: 2 * time.Second,
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	var stopping atomic.Bool
	agent.SlowSender(host, func() {
		if stopping.Load() {
			time.Sleep(100 * time.Millisecond) //nolint:forbidigo // a slow connection during the stop
		}
	})
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	require.Equal(t, run, <-executor.started)
	stopping.Store(true)
	cancel()
	require.NoError(t, <-ended)
	<-leader.closed
	frames := leader.received(t)
	released := slices.IndexFunc(frames, func(frame any) bool { r, ok := frame.(protocol.Released); return ok && r.Assignment == run })
	require.GreaterOrEqual(t, released, 0, "the stopped run's released reached the leader")
	last, ok := frames[len(frames)-1].(protocol.CapacityReport)
	require.True(t, ok, "the last frame is a capacity")
	require.Empty(t, last.Occupied, "the last capacity has no slot occupied")
	require.Zero(t, last.Free, "a stopped agent offers no slot")
}

// A welcome that names no workspace bounds (an older leader) clears the bounds an earlier welcome
// named: the agent's checkouts are refused until a welcome names them again (B82).
func TestAWelcomeWithoutBoundsClearsTheEarlierOnes(t *testing.T) {
	t.Parallel()
	run := uuid.New()
	leader := newLeaderFake(t, run, true) // its welcome names no bounds
	runtimeSocket, _ := runtimeAnswering(t)
	executor := blockingRuns{started: make(chan uuid.UUID, 1)}
	bounds := &checkout.Bounds{}
	bounds.Set(model.TreeBounds{MaximumFiles: 10, MaximumBytes: 100}) // a newer leader's, before
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: bounds,
		ServerURL:       leader.server.URL, Key: "a key", Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(executor, nil), Store: newMemoryStore(), StopBound: 2 * time.Second,
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()

	require.Equal(t, run, <-executor.started, "the welcome came before the assignment")
	_, known := bounds.Get()
	require.False(t, known, "the welcome without bounds cleared them")
	cancel()
	require.NoError(t, <-ended)
}

// A sandbox's removal that waits for its context does not hold the agent's stop past its bound:
// the end of the state machine ends it (B86).
func TestABlockedRemovalEndsWithTheStopsBound(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	runtimeSocket, _ := runtimeAnswering(t)
	executor := blockedRemovals{started: make(chan uuid.UUID, 1)}
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(executor, nil), Store: newMemoryStore(), StopBound: time.Second, SaveBound: time.Second,
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	requestRef(t, application, commit)
	<-executor.started
	cancel()
	select {
	case err := <-ended:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the stop outlived its bound of 1 s by far")
	}
}

// blockedRemovals executes until its context ends; its sandbox's removal waits for its own.
type blockedRemovals struct{ started chan uuid.UUID }

func (b blockedRemovals) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	started(time.Now())
	b.started <- assign.Assignment
	<-ctx.Done()
	return runs.Execution{
		Outcome: protocol.Outcome{Verdict: "errored", Summary: "stopped"},
		Release: func(ctx context.Context) (runs.Release, error) {
			<-ctx.Done()
			return runs.Release{}, ctx.Err()
		},
	}
}

// relayFake records what the host hands the log relay.
type relayFake struct {
	mutex    sync.Mutex
	resends  []protocol.Resend
	welcomes int
	delivers int
	followed []runs.Pair
	restored []bool
	closed   int
	order    []string
	settled  []runs.Pair
	endings  []runs.Ending
	atFlush  func() // called in Flush, if set
	// settledTakes is how long Settled takes before it returns; set before the Host starts.
	settledTakes time.Duration
}

func (r *relayFake) Resend(data []byte) error {
	var resend protocol.Resend
	if err := protocol.Decode(data, &resend); err != nil {
		return err
	}
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.resends = append(r.resends, resend)
	return nil
}

func (r *relayFake) Welcomed(protocol.Welcome) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.welcomes++
}

func (r *relayFake) Deliver() {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.delivers++
}

func (r *relayFake) Follow(pair runs.Pair, restored bool) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.followed = append(r.followed, pair)
	r.restored = append(r.restored, restored)
	r.order = append(r.order, "follow")
}

func (r *relayFake) Flush(context.Context) error {
	r.mutex.Lock()
	r.order = append(r.order, "flush")
	atFlush := r.atFlush
	r.mutex.Unlock()
	if atFlush != nil {
		atFlush()
	}
	return nil
}

func (r *relayFake) Close() {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.closed++
	r.order = append(r.order, "close")
}

func (r *relayFake) Settled(pair runs.Pair, why runs.Ending) {
	time.Sleep(r.settledTakes) //nolint:forbidigo // a Settled that takes its time
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.settled = append(r.settled, pair)
	r.endings = append(r.endings, why)
	r.order = append(r.order, "settled")
}

// The host hands the log relay the leader's resend, each welcome, each delivering connection and
// each pair the leader settled; the state machine sees no resend (B89).
func TestTheRelayGetsWhatIsItsOwn(t *testing.T) {
	t.Parallel()
	run := uuid.New()
	leader := newLeaderFake(t, run, true, protocol.Resend{Type: protocol.TypeResend, Assignment: run, Offset: 3})
	runtimeSocket, _ := runtimeAnswering(t)
	relay := &relayFake{}
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       leader.server.URL, Key: "a key", Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
		Relay:  func(*socket.Socket) agent.Relay { return relay },
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	require.Eventually(t, func() bool {
		relay.mutex.Lock()
		defer relay.mutex.Unlock()
		return len(relay.resends) == 1 && len(relay.settled) == 1
	}, liveness, 10*time.Millisecond)
	cancel()
	require.NoError(t, <-ended)
	relay.mutex.Lock()
	defer relay.mutex.Unlock()
	require.Equal(t, int64(3), relay.resends[0].Offset)
	require.Equal(t, runs.Pair{Assignment: run, Fence: 1}, relay.settled[0])
	require.Equal(t, []runs.Ending{runs.EndSettled}, relay.endings)
	require.Equal(t, []runs.Pair{{Assignment: run, Fence: 1}}, relay.followed)
	require.Equal(t, []bool{false}, relay.restored, "a starting pair's log is not final")
	require.Equal(t, 1, relay.closed, "closed once the agent ended")
	require.Equal(t, []string{"follow", "settled", "flush", "close"}, relay.order, "flushed after its hooks, closed last: no call after Close")
	require.Equal(t, 1, relay.welcomes)
	require.Equal(t, 1, relay.delivers)
}

// A runtime whose cgroups the start check cannot prove refuses the agent's start before it offers
// a slot (B88).
func TestUnprovenCgroupsRefuseTheStart(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Store: newMemoryStore(),
		Executions: func(context.Context, agent.Identity, containers.Runtime) (agent.Executions, error) {
			return fakeExecutions{Executor: greenRuns{}, proof: errors.New("the runtime runs the cgroupfs cgroup driver")}, nil
		},
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	err = host.Start(context.WithoutCancel(t.Context()), agent.Identity{Instance: uuid.New(), Session: uuid.New()})
	require.ErrorContains(t, err, "cgroupfs")
	require.Error(t, host.Checks()["leftovers"](t.Context()), "never ready")
}

// No slot counts before the runtime's event stream first opened, whatever else is ready: a sandbox
// is never created before the stream that tells its end (B88, B91).
func TestNoAssignmentBeforeTheEventStreamOpened(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	host := hosting{runtime: runtimeWithoutEvents(t), session: uuid.New(), store: newMemoryStore()}
	hostedAs(t, application, key, host)
	run := requestRef(t, application, commit) // queued: its intake decided it
	testwait.Never(t, func() bool {
		current, err := application.Runs.ByID(t.Context(), run)
		return err == nil && current.State != model.RunStateQueued
	}, time.Second, 10*time.Millisecond, "no free slot before the event stream opened")
}

// proofWaitingOnShutdown are fakeExecutions whose start check removes its probe on the agent's
// shutdown context, as the executor's release does, and says when it began.
type proofWaitingOnShutdown struct {
	fakeExecutions
	shutdown context.Context //nolint:containedctx // the agent's shutdown, as the executor holds it
	proving  chan struct{}
}

func (p proofWaitingOnShutdown) Prove(context.Context) error {
	close(p.proving)
	select { // the probe's removal: only the shutdown ends it, or the engine's own 2 min bound
	case <-p.shutdown.Done():
	case <-time.After(2 * time.Minute):
	}
	return p.shutdown.Err()
}

// A stop during the start check's probe removal ends within its bound: the stop's end ends the
// shutdown context before the agent's tasks are joined (B86).
func TestAStopDuringTheProbesRemovalKeepsItsBound(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	runtimeSocket, _ := runtimeAnswering(t)
	proving := make(chan struct{})
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Store: newMemoryStore(), StopBound: time.Second, SaveBound: time.Second,
		Executions: func(shutdown context.Context, _ agent.Identity, _ containers.Runtime) (agent.Executions, error) {
			return proofWaitingOnShutdown{fakeExecutions: fakeExecutions{Executor: greenRuns{}}, shutdown: shutdown, proving: proving}, nil
		},
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	<-proving
	cancel()
	select {
	case err := <-ended:
		require.NoError(t, err, "a stop is no failure, even during the start check")
	case <-time.After(10 * time.Second):
		t.Fatal("the stop waited for the probe's removal past its bound")
	}
}

// relayHost runs a Host with relay against leader, its store kept, until the test ends; cancel
// stops it, ended answers its Start.
func relayHost(t *testing.T, leader *leaderFake, relay *relayFake, kept runs.Store, executor runs.Executor) (cancel func(), ended <-chan error) {
	t.Helper()
	return relayHostBuilt(t, relayHosting{
		leader: leader, factory: func(*socket.Socket) agent.Relay { return relay }, kept: kept, executor: executor, stopBound: 5 * time.Second,
	})
}

// relayHosting is how relayHostBuilt runs its Host.
type relayHosting struct {
	leader    *leaderFake
	factory   func(*socket.Socket) agent.Relay
	kept      runs.Store
	executor  runs.Executor
	stopBound time.Duration
}

// relayHostBuilt is relayHost as hosts says, with the relay's factory and the stop's bound.
func relayHostBuilt(t *testing.T, hosts relayHosting) (cancel func(), ended <-chan error) {
	t.Helper()
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       hosts.leader.server.URL, Key: "a key", Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(hosts.executor, nil), Store: hosts.kept,
		Relay: hosts.factory, StopBound: hosts.stopBound,
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	result := make(chan error, 1)
	go func() { result <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	return stop, result
}

// A kept outcome's log reaches the relay as restored: the relay exists before the state machine's
// restore (B86, B89).
func TestTheRelayFollowsAKeptOutcomeRestored(t *testing.T) {
	t.Parallel()
	kept := newMemoryStore()
	decided := uuid.New()
	require.NoError(t, kept.WriteOutcome(protocol.Held{Assignment: decided, Fence: 1, Outcome: &protocol.Outcome{Verdict: "green"}}))
	relay := &relayFake{}
	slowFactory := func(*socket.Socket) agent.Relay { // a hook before the relay exists would be lost
		time.Sleep(200 * time.Millisecond) //nolint:forbidigo // a relay that takes its time to be built
		return relay
	}
	cancel, ended := relayHostBuilt(t, relayHosting{
		leader: newLeaderFake(t, uuid.New(), true), factory: slowFactory, kept: kept, executor: greenRuns{}, stopBound: 5 * time.Second,
	})
	require.Eventually(t, func() bool {
		relay.mutex.Lock()
		defer relay.mutex.Unlock()
		return slices.Contains(relay.followed, runs.Pair{Assignment: decided, Fence: 1})
	}, liveness, 10*time.Millisecond, "the relay learned the kept outcome's log")
	cancel()
	require.NoError(t, <-ended)
	relay.mutex.Lock()
	defer relay.mutex.Unlock()
	require.Equal(t, []bool{true}, relay.restored[:1], "its log is final on disk")
}

// The stop flushes the relay only once the leader has the stopped run's finished and the last
// capacity: the runs' last output follows their final frames (B86, B89).
func TestTheRelayIsFlushedAfterTheStopsLastFrames(t *testing.T) {
	t.Parallel()
	run := uuid.New()
	leader := newLeaderFake(t, run, true)
	executor := blockingRuns{started: make(chan uuid.UUID, 1)}
	relay := &relayFake{}
	sawFinished := make(chan bool, 1)
	relay.atFlush = func() {
		sawFinished <- assert.Eventually(t, func() bool {
			frames := leader.received(t)
			finished := slices.ContainsFunc(frames, func(frame any) bool { f, ok := frame.(protocol.Finished); return ok && f.Assignment == run })
			if !finished {
				return false
			}
			last, ok := frames[len(frames)-1].(protocol.CapacityReport)
			return ok && len(last.Occupied) == 0
		}, 2*time.Second, 10*time.Millisecond)
	}
	cancel, ended := relayHost(t, leader, relay, newMemoryStore(), executor)
	require.Equal(t, run, <-executor.started)
	cancel()
	require.NoError(t, <-ended)
	require.True(t, <-sawFinished, "at the relay's flush the leader had the finished and the last capacity")
}

// The start's sweep of orphaned logs and stale pins keeps every run the machine holds a pair of,
// also a restored one whose outcome the leader settled and the store removed before the sweep, and
// takes every other run's (B89, B92).
func TestTheOrphanSweepKeepsARestoredRun(t *testing.T) {
	t.Parallel()
	kept := newMemoryStore()
	restored := uuid.New()
	require.NoError(t, kept.WriteOutcome(protocol.Held{Assignment: restored, Fence: 1, Outcome: &protocol.Outcome{Verdict: "green"}}))
	leader := newLeaderFake(t, restored, true) // it settles the restored outcome's finished
	sweptHeld, unpinHeld := make(chan bool, 1), make(chan bool, 1)
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       leader.server.URL, Key: "a key", Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Store: kept,
		Executions: func(context.Context, agent.Identity, containers.Runtime) (agent.Executions, error) {
			return fakeExecutions{
				Executor: greenRuns{},
				removeLeftovers: func(ctx context.Context) error { // slow: the leader settles meanwhile
					assert.Eventually(t, kept.empty, liveness, 10*time.Millisecond, "the settled outcome is removed before the sweep")
					return nil
				},
				sweep: func(held func(uuid.UUID) bool) { sweptHeld <- held(restored) },
				unpinStale: func(held func(runs.Pair) bool) {
					unpinHeld <- held(runs.Pair{Assignment: restored, Fence: 1}) && !held(runs.Pair{Assignment: restored, Fence: 2})
				},
			}, nil
		},
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	require.True(t, <-sweptHeld, "the sweep keeps the restored run's log")
	require.True(t, <-unpinHeld, "the start's unpin keeps the restored run's pin and takes a run the machine does not hold")
	cancel()
	require.NoError(t, <-ended)
}

// orderOfAStop is the relay's calls when the leader settles the run the stop ended, whose
// Settled takes settledTakes, under the stop's bound.
func orderOfAStop(t *testing.T, settledTakes, stopBound time.Duration) []string {
	t.Helper()
	run := uuid.New()
	leader := newLeaderFake(t, run, true)
	executor := blockingRuns{started: make(chan uuid.UUID, 1)}
	relay := &relayFake{settledTakes: settledTakes}
	cancel, ended := relayHostBuilt(t, relayHosting{
		leader: leader, factory: func(*socket.Socket) agent.Relay { return relay }, kept: newMemoryStore(), executor: executor, stopBound: stopBound,
	})
	require.Equal(t, run, <-executor.started)
	cancel()
	require.NoError(t, <-ended)
	relay.mutex.Lock()
	defer relay.mutex.Unlock()
	return slices.Clone(relay.order)
}

// The stop flushes the relay only once the hooks it queued have run: the Settled of the run the
// stop ended comes before the flush (B86, B89).
func TestTheRelaysFlushWaitsForTheStopsHooks(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{"follow", "settled", "flush", "close"}, orderOfAStop(t, 300*time.Millisecond, 5*time.Second))
}

// The relay is closed only once its last hook returned, even one still running when the stop's
// bound ended the agent's tasks: no call after Close (B89).
func TestTheRelayClosesAfterItsLastHook(t *testing.T) {
	t.Parallel()
	order := orderOfAStop(t, 2*time.Second, time.Second) // the flush gives up while Settled runs
	require.Equal(t, "close", order[len(order)-1])
	require.Less(t, slices.Index(order, "settled"), slices.Index(order, "close"))
}

// A sweep of stale pins that fails stops nothing: it is said degraded and the agent offers its
// slots all the same (B92).
func TestAFailedPinSweepStopsNothing(t *testing.T) {
	t.Parallel()
	for name, sweep := range map[string]error{"failed": errors.New("the store cannot be read"), "succeeded": nil} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			said := pinSweepSaid(t, sweep)
			require.Equal(t, map[string]any{"pins_malformed": 2, "pins_malformed_names": "a-x,b-0"}, said["agent"], "the pins kept as malformed are said")
			if sweep != nil {
				require.Equal(t, true, said["degraded"])
			} else {
				require.Nil(t, said["degraded"], "a sweep that kept malformed pins succeeded")
				require.Equal(t, "success", said["outcome"])
			}
		})
	}
}

// pinSweepSaid starts an agent whose start's sweep answers sweep and two malformed pins, runs one run
// to its verdict, and answers the sweep's event.
func pinSweepSaid(t *testing.T, sweep error) map[string]any {
	t.Helper()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	events := newEvents()
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       application.Server.URL, Key: key, Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: events.emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Store: newMemoryStore(),
		Executions: func(context.Context, agent.Identity, containers.Runtime) (agent.Executions, error) {
			return fakeExecutions{Executor: greenRuns{}, unpinStaleError: sweep, malformedPins: []string{"a-x", "b-0"}}, nil
		},
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	run := requestRef(t, application, commit)
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict, "the agent took runs whatever the sweep did")
	said := events.await(t, "agent.unpin_stale")
	cancel()
	require.NoError(t, <-ended)
	return said
}

// A stop whose flush used most of its bound closes the connection within what is left of it: a
// leader that never answers the close holds the agent to the stop's 25 s (here 2 s), never 10 s
// beyond it, which a container's stop grace would cut with a kill mid-handshake (B86).
func TestTheStopsCloseWaitsOnlyWhatIsLeftOfItsBound(t *testing.T) {
	t.Parallel()
	leader := newLeaderFake(t, uuid.New(), true)
	leader.silentClose.Store(true)
	relay := &relayFake{atFlush: func() { time.Sleep(1700 * time.Millisecond) }} //nolint:forbidigo // a flush that takes most of the bound
	const bound = 2 * time.Second
	cancel, ended := relayHostBuilt(t, relayHosting{
		leader: leader, factory: func(*socket.Socket) agent.Relay { return relay }, kept: newMemoryStore(), executor: greenRuns{}, stopBound: bound,
	})
	require.Eventually(t, func() bool { return len(leader.received(t)) > 0 }, liveness, 10*time.Millisecond, "connected")
	stopping := time.Now()
	cancel()
	require.NoError(t, <-ended)
	require.Less(t, time.Since(stopping), bound+time.Second, "the stop's bound held, the close's wait within it")
}

// runtimeImageID is the id runtimeAnswering answers for every image.
const runtimeImageID = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

// movingRuns is an Executor that refuses an assignment of fence 1 for its image moved to moved, and
// ends every other one green on the digest its manifest names.
type movingRuns struct{ moved string }

func (m movingRuns) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	release := func(context.Context) (runs.Release, error) {
		return runs.Release{Sandbox: "sandbox-" + assign.Assignment.String()}, nil
	}
	if assign.Fence == 1 {
		return runs.Execution{Outcome: protocol.Outcome{Verdict: "errored", Summary: "the image moved"}, Stale: map[string]string{assign.Image: m.moved}, Release: release}
	}
	execution := greenRuns{}.Execute(ctx, assign, started)
	execution.Digest = assign.Manifest[0].Digest
	return execution
}

// The agent reports the digest its runtime reads for each target's image, the leader binds the
// run's manifest to it; an image that moved by the agent's execution is refused with stale, the
// run assigned again with the digest read, and it runs on that one (B83, B91).
func TestTheAgentsPoolBindsTheRunAndAStaleAssignsItAgain(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	created, err := application.Projects.ByName(t.Context(), "builder")
	require.NoError(t, err)
	projectID := created.ID
	moved := "sha256:" + string(make64('d'))
	hostedAs(t, application, key, hosting{session: uuid.New(), store: newMemoryStore(), executor: movingRuns{moved: moved}})
	require.Eventually(t, func() bool {
		return application.Agents.PoolDigest(keyID, projectID, "example.com/sandbox:1") == runtimeImageID
	},
		liveness, 10*time.Millisecond, "the agent's pool report")

	run := requestRef(t, application, commit)
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Equal(t, int64(2), finished.Fence(), "assigned again once")
	require.Equal(t, moved, finished.ImageDigest, "it ran on the digest it read")
}

// The agent's pool reads its targets' digests again at its rhythm: an image pulled again under its
// tag reaches the leader without a run that reads it (B83), 10 s by default.
func TestTheAgentsPoolReportsAMovedImageAtItsRhythm(t *testing.T) {
	t.Parallel()
	require.Equal(t, 10*time.Second, agent.PoolRhythm, "B83's window")
	application := onAgents(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	project(t, application)
	created, err := application.Projects.ByName(t.Context(), "builder")
	require.NoError(t, err)
	id := &atomic.Pointer[string]{}
	id.Store(new(runtimeImageID))
	runtimeSocket, _, _ := runtimeOfImage(t, true, id)
	hostedAs(t, application, key, hosting{runtime: runtimeSocket, session: uuid.New(), store: newMemoryStore(), poolRhythm: 50 * time.Millisecond})
	require.Eventually(t, func() bool {
		return application.Agents.PoolDigest(keyID, created.ID, "example.com/sandbox:1") == runtimeImageID
	},
		liveness, 10*time.Millisecond)
	moved := "sha256:" + string(make64('e'))
	id.Store(&moved)
	require.Eventually(t, func() bool { return application.Agents.PoolDigest(keyID, created.ID, "example.com/sandbox:1") == moved },
		liveness, 10*time.Millisecond, "reported at the pool's rhythm, no run read it")
}

// A target's image the runtime lacks is pulled off the runs' path, and the report after it names
// its digest (B145).
func TestTheAgentPullsATargetsImageAndReportsIt(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	keyID, key := application.IssueAgentKey(t, "agent-1")
	project(t, application)
	created, err := application.Projects.ByName(t.Context(), "builder")
	require.NoError(t, err)
	runtimeSocket, pulls := runtimeThatPulls(t)
	directory := t.TempDir()
	hostedAs(t, application, key, hosting{runtime: runtimeSocket, session: uuid.New(), store: newMemoryStore(), images: directory})

	require.Eventually(t, func() bool {
		return application.Agents.PoolDigest(keyID, created.ID, "example.com/sandbox:1") == runtimeImageID
	}, liveness, 10*time.Millisecond)
	require.Equal(t, int32(1), pulls.Load())
}

// runtimeThatPulls is a runtime that holds no image until it was asked to pull one.
func runtimeThatPulls(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "pulls") // a unix socket's path is short
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	socket := filepath.Join(directory, "engine.sock")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	require.NoError(t, err)
	pulls := &atomic.Int32{}
	server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Api-Version", "1.47")
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(request.URL.Path, "/_ping"):
			_, _ = writer.Write([]byte("OK"))
		case strings.HasSuffix(request.URL.Path, "/events"):
			writer.WriteHeader(http.StatusOK)
			writer.(http.Flusher).Flush()
			<-request.Context().Done()
		case strings.HasSuffix(request.URL.Path, "/images/create"):
			pulls.Add(1)
			_, _ = writer.Write([]byte(`{"status":"Downloaded"}`))
		case strings.Contains(request.URL.Path, "/images/") && pulls.Load() > 0:
			_, _ = writer.Write([]byte(`{"Id":"` + runtimeImageID + `"}`))
		default:
			http.NotFound(writer, request)
		}
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return socket, pulls
}
