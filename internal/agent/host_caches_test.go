package agent_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/testwait"
	"github.com/govengers/telemetry"
)

// cachesCalls records, in order, what a host does with its executions' caches and around it.
type cachesCalls struct {
	mutex sync.Mutex
	calls []string
	// removed hears of the removal of what was set aside, which runs beside the rest.
	removed chan struct{}
	// saveTime is the time the stop gave the last save.
	saveTime time.Duration
	// proving, when set, is closed as the start's proof begins, which then lasts until the agent
	// ends.
	proving chan struct{}
}

func (c *cachesCalls) add(call string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.calls = append(c.calls, call)
}

func (c *cachesCalls) all() []string {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return append([]string(nil), c.calls...)
}

// provingExecutions record the start's proof among the calls.
type provingExecutions struct {
	fakeExecutions
	calls *cachesCalls
}

func (p provingExecutions) Prove(ctx context.Context) error {
	p.calls.add("prove")
	if p.calls.proving == nil {
		return nil
	}
	close(p.calls.proving)
	<-ctx.Done()
	return ctx.Err()
}

// lateRemovals are runs whose sandbox is removed only once removed is closed.
type lateRemovals struct {
	started chan uuid.UUID
	removed chan struct{}
}

func (l lateRemovals) Execute(ctx context.Context, assign protocol.Assign, started func(time.Time)) runs.Execution {
	started(time.Now())
	l.started <- assign.Assignment
	<-ctx.Done()
	return runs.Execution{Release: func(context.Context) (runs.Release, error) {
		<-l.removed
		return runs.Release{}, nil
	}}
}

// cachesHostOf is a host with one run of executor, under a leader that assigns it.
func cachesHostOf(t *testing.T, executor runs.Executor, saveBound time.Duration, useCaches error) (*agent.Host, *cachesCalls, uuid.UUID) {
	t.Helper()
	run := uuid.New()
	leader := newLeaderFake(t, run, true)
	runtimeSocket, _ := runtimeAnswering(t)
	calls := &cachesCalls{removed: make(chan struct{})}
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture:    architecture,
		WorkspaceBounds: &checkout.Bounds{},
		ServerURL:       leader.server.URL, Key: "a key", Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Store: newMemoryStore(), StopBound: 2 * time.Second, SaveBound: saveBound,
		Executions: func(context.Context, agent.Identity, containers.Runtime) (agent.Executions, error) {
			return provingExecutions{calls: calls, fakeExecutions: fakeExecutions{
				Executor: executor,
				removeLeftovers: func(context.Context) error {
					calls.add("leftovers")
					return nil
				},
				useCaches: func() error {
					calls.add("use")
					return useCaches
				},
				saveCaches: func(ctx context.Context) {
					if deadline, bounded := ctx.Deadline(); bounded {
						calls.saveTime = time.Until(deadline)
					}
					calls.add("save")
				},
				removeSetAside: func() { close(calls.removed) },
			}}, nil
		},
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	return host, calls, run
}

// The caches are marked in use once the leftovers are gone and before the first sandbox, the
// start's proof among them, and saved at the stop once no run executes (B177).
func TestTheAgentUsesItsCachesBeforeItsFirstSandboxAndSavesThemAtItsStop(t *testing.T) {
	t.Parallel()
	executor := blockingRuns{started: make(chan uuid.UUID, 1)}
	host, calls, run := cachesHostOf(t, executor, 0, nil)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	require.Equal(t, run, <-executor.started)
	<-calls.removed // what the start set aside goes once the start is done

	cancel()

	require.NoError(t, <-ended)
	require.Equal(t, []string{"leftovers", "use", "prove", "save"}, calls.all())
	require.InDelta(t, time.Minute, calls.saveTime, float64(time.Second), "the write to the drive is bounded")
}

// A stop before the start is done, after it marked the caches in use, asks for their save all the
// same. These executions are fakes: the real proof's sandbox is held meanwhile, and then
// SaveCaches saves nothing.
func TestAStopDuringTheStartsProofSavesTheCaches(t *testing.T) {
	t.Parallel()
	host, calls, _ := cachesHostOf(t, greenRuns{}, 0, nil)
	calls.proving = make(chan struct{})
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	<-calls.proving

	cancel()

	require.NoError(t, <-ended)
	require.Equal(t, []string{"leftovers", "use", "prove", "save"}, calls.all())
}

// An agent that cannot mark its caches makes no sandbox and saves nothing.
func TestAnAgentThatCannotMarkItsCachesDoesNotStart(t *testing.T) {
	t.Parallel()
	host, calls, _ := cachesHostOf(t, greenRuns{}, 0, errors.New("read-only file system"))

	err := host.Start(context.WithoutCancel(t.Context()), agent.Identity{Instance: uuid.New(), Session: uuid.New()})

	require.ErrorContains(t, err, "agent: the caches: read-only file system")
	require.Equal(t, []string{"leftovers", "use"}, calls.all())
}

// A sandbox whose removal is still under way at the stop's bound may write on: nothing is saved.
func TestAStopWithARunThatStillExecutesSavesNoCaches(t *testing.T) {
	t.Parallel()
	executor := blockedRemovals{started: make(chan uuid.UUID, 1)}
	host, calls, _ := cachesHostOf(t, executor, time.Second, nil)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	<-executor.started

	cancel()

	require.NoError(t, <-ended)
	require.NotContains(t, calls.all(), "save")
}

// A removal that outlasts the stop's bound is waited for within the save's, and the caches are
// saved behind it.
func TestARemovalPastTheStopsBoundIsWaitedForBeforeTheCachesAreSaved(t *testing.T) {
	t.Parallel()
	executor := lateRemovals{started: make(chan uuid.UUID, 1), removed: make(chan struct{})}
	host, calls, _ := cachesHostOf(t, executor, 0, nil)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	<-executor.started
	cancel()
	testwait.Never(t, func() bool { return len(ended) > 0 }, 2500*time.Millisecond, 100*time.Millisecond, "the stop's bound of 2 s passed")

	close(executor.removed)

	require.NoError(t, <-ended)
	require.Contains(t, calls.all(), "save")
}
