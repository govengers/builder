package service_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// An agent's runs' policy is the agent's sandbox, the leader's workspace bounds, the agent's log
// bounds (runlog's, 15 MiB of head and 1 MiB of tail) and the caches, without a Go environment for
// a command recipe's run; each of them changes it (B74, B83).
func TestAnAgentsRunsPolicyCoversItsBoundsAndCaches(t *testing.T) {
	t.Parallel()
	agent := model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Version: "1", GoArch: "amd64", GoLevel: "v1", Limits: model.AgentLimits{CPUs: 2, MemoryBytes: 1 << 30, Processes: 512}}
	bounds := model.TreeBounds{MaximumFiles: 9, MaximumBytes: 7}
	expected := model.ExecutionPolicy{
		Sandbox: model.AgentSandboxPolicy(agent), WorkspaceBytes: 7, WorkspaceFiles: 9, LogHead: 15 << 20, LogTail: 1 << 20, Caches: model.SandboxCaches,
	}
	require.Equal(t, expected.Fingerprint(), service.AgentExecutionPolicy(bounds)(agent))
	for name, changed := range map[string]model.ExecutionPolicy{
		"workspace bytes": {Sandbox: expected.Sandbox, WorkspaceBytes: 8, WorkspaceFiles: 9, LogHead: 15 << 20, LogTail: 1 << 20, Caches: model.SandboxCaches},
		"log head":        {Sandbox: expected.Sandbox, WorkspaceBytes: 7, WorkspaceFiles: 9, LogHead: 1, LogTail: 1 << 20, Caches: model.SandboxCaches},
		"caches":          {Sandbox: expected.Sandbox, WorkspaceBytes: 7, WorkspaceFiles: 9, LogHead: 15 << 20, LogTail: 1 << 20},
	} {
		require.NotEqual(t, changed.Fingerprint(), service.AgentExecutionPolicy(bounds)(agent), name)
	}
	require.NotEqual(t, service.AgentExecutionPolicy(model.TreeBounds{MaximumFiles: 10, MaximumBytes: 7})(agent), service.AgentExecutionPolicy(bounds)(agent),
		"the leader's bounds are its own")
}
