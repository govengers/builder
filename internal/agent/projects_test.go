package agent

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
)

type executorFunc func(assign protocol.Assign) runs.Execution

func (f executorFunc) Execute(_ context.Context, assign protocol.Assign, _ func(time.Time)) runs.Execution {
	return f(assign)
}

// The server's routing is not trusted: a restricted agent runs no assignment of another project,
// nor one that names none, and its refusal is errored, never a red.
func TestARestrictedAgentRunsNoOtherProjectsAssignment(t *testing.T) {
	t.Parallel()
	var executed []string
	executor := restricted{Executor: executorFunc(func(assign protocol.Assign) runs.Execution {
		executed = append(executed, assign.ProjectName)
		return runs.Execution{Outcome: protocol.Outcome{Verdict: string(model.VerdictGreen)}}
	}), projects: model.AgentProjects{"own"}}

	for _, name := range []string{"other", ""} {
		execution := executor.Execute(t.Context(), protocol.Assign{ProjectName: name}, nil)
		require.Equal(t, string(model.VerdictErrored), execution.Outcome.Verdict)
		require.Equal(t, "the agent does not take project "+name, execution.Outcome.Summary)
		require.Nil(t, execution.Release, "nothing was created")
	}
	require.Empty(t, executed)

	executor.Execute(t.Context(), protocol.Assign{ProjectName: "own"}, nil)
	require.Equal(t, []string{"own"}, executed)
}

// It reads, and so pulls, no other project's image, whatever targets the server sends.
func TestARestrictedAgentKeepsNoOtherProjectsTarget(t *testing.T) {
	t.Parallel()
	pool := &pool{projects: model.AgentProjects{"own"}, wake: make(chan struct{}, 1)}
	targets := []protocol.PoolTarget{{ProjectName: "other", Image: "b"}, {ProjectName: "own", Image: "a"}}

	pool.welcomed(protocol.Welcome{PoolGeneration: 1, PoolTargets: targets})
	require.Equal(t, targets[1:], pool.targets)

	pool.projects = nil
	pool.welcomed(protocol.Welcome{PoolGeneration: 1, PoolTargets: targets})
	require.Equal(t, targets, pool.targets)
}
