package agent_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/model"
)

// The host carries its projects to every place that asks for them: its hello names them, it reads
// no other project's target, and another project's assignment ends errored unexecuted (B158).
func TestARestrictedHostNamesItsProjectsAndRunsNoOther(t *testing.T) {
	t.Parallel()
	own, other := uuid.New(), uuid.New()
	leader := newLeaderFake(t, uuid.New(), true) // its assignment names no project
	leader.targets = []protocol.PoolTarget{
		{Project: other, ProjectName: "other", Image: "example.com/other:1"},
		{Project: own, ProjectName: "own", Image: "example.com/own:1"},
	}
	runtimeSocket, _ := runtimeAnswering(t)
	host, err := agent.NewHost(&agent.HostOptions{
		Architecture: architecture, WorkspaceBounds: &checkout.Bounds{}, Projects: model.AgentProjects{"own"},
		ServerURL: leader.server.URL, Key: "a key", Runtime: dockerAt(runtimeSocket), Runs: 1,
		Limits: protocol.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64}, Version: "test", Emitter: newEvents().emitter(),
		Registerer: telemetry.NewRegistry(), Namespace: "builder", Executions: fakeExecutionsOf(greenRuns{}, nil), Store: newMemoryStore(),
		PoolRhythm: 100 * time.Millisecond, StopBound: 2 * time.Second,
		Rhythm: socket.Rhythm{PingInterval: 200 * time.Millisecond, IdleTimeout: time.Second, BackoffFirst: 50 * time.Millisecond, BackoffCap: 400 * time.Millisecond},
	})
	require.NoError(t, err)
	agent.RoomForImages(host)
	ctx, stop := context.WithCancel(context.WithoutCancel(t.Context()))
	ended := make(chan error, 1)
	go func() { ended <- host.Start(ctx, agent.Identity{Instance: uuid.New(), Session: uuid.New()}) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-ended)
	})

	var hello protocol.Hello
	var finished protocol.Finished
	var reported protocol.Pool
	require.Eventually(t, func() bool {
		leader.mutex.Lock()
		defer leader.mutex.Unlock()
		for _, data := range leader.frames {
			switch kind, _ := protocol.TypeOf(data); kind {
			case protocol.TypeHello:
				_ = json.Unmarshal(data, &hello)
			case protocol.TypeFinished:
				_ = json.Unmarshal(data, &finished)
			case protocol.TypePool:
				_ = json.Unmarshal(data, &reported)
			}
		}
		return finished.Outcome.Verdict != "" && len(reported.Projects) > 0
	}, 20*time.Second, 20*time.Millisecond)

	require.Equal(t, model.AgentProjects{"own"}, hello.Projects)
	require.Equal(t, string(model.VerdictErrored), finished.Outcome.Verdict)
	require.Contains(t, finished.Outcome.Summary, "the agent does not take project")
	require.Len(t, reported.Projects, 1)
	require.Equal(t, own, reported.Projects[0].Project)
}
