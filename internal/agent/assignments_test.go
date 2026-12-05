package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// greenRuns is an Executor whose executions end green at once.
type greenRuns struct{}

func (greenRuns) Execute(_ context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	started(time.Now())
	exit := 0
	return runs.Execution{
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}, Digest: "sha256:" + string(make64('a')), Stages: json.RawMessage(`{}`),
		Release: func(context.Context) (runs.Release, error) {
			return runs.Release{Sandbox: "sandbox-" + assign.Run.String()}, nil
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
	released map[runs.Pair]protocol.Released
}

func newMemoryStore() *memoryStore {
	return &memoryStore{outcomes: map[runs.Pair]protocol.Held{}, released: map[runs.Pair]protocol.Released{}}
}

func (s *memoryStore) WriteOutcome(held protocol.Held) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.outcomes[runs.Pair{Run: held.Run, Fence: held.Fence}] = held
	return nil
}

func (s *memoryStore) RemoveOutcome(key runs.Pair) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.outcomes, key)
	return nil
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
	s.released[runs.Pair{Run: released.Run, Fence: released.Fence}] = released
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

// hosting is how a test's Host runs: its session, its store and its removal of an earlier
// process's leftovers (none when nil).
type hosting struct {
	session         uuid.UUID
	store           runs.Store
	removeLeftovers func(context.Context) error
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
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		ServerURL: application.Server.URL, Key: key, DockerSocket: runtimeSocket, Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executor: greenRuns{}, Store: hosts.store,
		RemoveLeftovers: hosts.removeLeftovers,
		Rhythm:          socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	result := make(chan error, 1)
	go func() { result <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: hosts.session}) }()
	return stop, result
}

// The agent takes a run the leader assigns, runs it and reports its verdict, which the record
// writes; the leader's settled ends what the agent keeps (B83, B84, B86).
func TestTheAgentRunsAnAssignmentToItsVerdict(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	commit := project(t, application)
	store := newMemoryStore()
	hosted(t, application, key, uuid.New(), store)
	run := requestRef(t, application, commit)
	finished := awaitRun(t, application, run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictGreen, finished.Verdict)
	require.Eventually(t, store.empty, liveness, 10*time.Millisecond, "settled: the outcome and the release go")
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
		Run: assign.Run, Fence: assign.Fence, Outcome: &protocol.Outcome{Verdict: "green", ExitCode: &exit},
		Digest: "sha256:" + string(make64('b')), Stages: json.RawMessage(`{}`),
	}))
	hosted(t, application, key, uuid.New(), store) // the restarted process: another session
	finished := awaitRun(t, application, assign.Run, func(run model.Run) bool { return run.State == model.RunStateFinished })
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
	require.NoError(t, store.WriteOutcome(protocol.Held{Run: assign.Run, Fence: assign.Fence, Outcome: &protocol.Outcome{Verdict: "green", ExitCode: &exit}}))
	hosted(t, application, key, session, store) // the stopped process wakes up: the same session
	ended := awaitRun(t, application, assign.Run, func(run model.Run) bool { return run.State == model.RunStateFinished })
	require.Equal(t, model.VerdictErrored, ended.Verdict)
	require.Equal(t, model.SummaryLostAgent, ended.Summary)
	require.Eventually(t, store.empty, liveness, 10*time.Millisecond, "settled: the agent lets go of it")
}

// blockingRuns is an Executor whose executions run until their context ends.
type blockingRuns struct{ started chan uuid.UUID }

func (b blockingRuns) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	started(time.Now())
	b.started <- assign.Run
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
		ServerURL: application.Server.URL, Key: key, DockerSocket: runtimeSocket, Runs: 2,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executor: executor, Store: newMemoryStore(),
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
