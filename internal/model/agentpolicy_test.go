package model_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// agentOf is an agent's hello as the policy reads it.
func agentOf(limits model.AgentLimits) model.AgentConnection {
	return model.AgentConnection{Version: "1.2.3", GoArch: "amd64", GoLevel: "v1", Limits: limits}
}

// An agent's sandbox policy names, literally, the agent's version and architecture, its limits and
// the sandbox's fixed settings with B90's environment (B70, B74, B90, B130).
func TestAnAgentsSandboxPolicyNamesWhatItsSandboxesRunWith(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{
		"executor=agent", "version=1.2.3", "goarch=amd64", "golevel=v1", "user=1000:1000", "cpus=2",
		"memory=1073741824", "memory-swap=1073741824", "pids-limit=512",
		"entrypoint=/opt/builder/builder", "entrypoint=runner", "cap-drop=ALL", "security-opt=no-new-privileges",
		"tmpfs=/tmp:" + model.SandboxTmpfsOptions(256<<20),
		"env=HOME=/home/builder", "env=TZ=UTC", "env=CI=true", "env=GOCACHE=/cache/go-build", "env=GOMODCACHE=/cache/go-mod",
		"env=BUN_INSTALL_CACHE_DIR=/cache/bun", "env=GOLANGCI_LINT_CACHE=/cache/golangci-lint",
	}, model.AgentSandboxPolicy(agentOf(model.AgentLimits{CPUs: 2, MemoryBytes: 1 << 30, Processes: 512, TmpfsBytes: 256 << 20})))
}

// Every value of the hello the policy reads changes it, the tmpfs among them; no tmpfs is named
// only when there is one.
func TestAnAgentsSandboxPolicyChangesWithEveryValue(t *testing.T) {
	t.Parallel()
	limits := model.AgentLimits{CPUs: 2, MemoryBytes: 1 << 30, Processes: 512, TmpfsBytes: 256 << 20}
	base := agentOf(limits)
	policy := model.AgentSandboxPolicy(base)
	changes := map[string]func(agent *model.AgentConnection){
		"cpus":      func(agent *model.AgentConnection) { agent.Limits.CPUs = 3 },
		"memory":    func(agent *model.AgentConnection) { agent.Limits.MemoryBytes = 2 << 30 },
		"processes": func(agent *model.AgentConnection) { agent.Limits.Processes = 1024 },
		"tmpfs":     func(agent *model.AgentConnection) { agent.Limits.TmpfsBytes = 0 },
		"version":   func(agent *model.AgentConnection) { agent.Version = "1.2.4" },
		"goarch":    func(agent *model.AgentConnection) { agent.GoArch = "arm64" },
		"golevel":   func(agent *model.AgentConnection) { agent.GoLevel = "v3" },
	}
	for name, change := range changes {
		changed := base
		change(&changed)
		require.NotEqual(t, policy, model.AgentSandboxPolicy(changed), name)
	}
	require.NotContains(t, strings.Join(model.AgentSandboxPolicy(agentOf(model.AgentLimits{CPUs: 2, MemoryBytes: 1 << 30, Processes: 512})), ","), "tmpfs=")
	require.Equal(t, policy, model.AgentSandboxPolicy(base), "a function of the hello alone")
}
