package model_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// An agent's sandbox policy names its limits and the executor's fixed settings, and every limit
// changes it, the tmpfs among them; no tmpfs is named only when there is one (B70, B74, B90).
func TestAnAgentsSandboxPolicyChangesWithEveryLimit(t *testing.T) {
	t.Parallel()
	base := model.AgentLimits{CPUs: 2, MemoryBytes: 1 << 30, Processes: 512, TmpfsBytes: 256 << 20}
	policy := model.AgentSandboxPolicy(base)
	require.Contains(t, policy, "executor=agent")
	require.Contains(t, policy, "env=TZ=UTC")
	require.Contains(t, policy, "tmpfs="+model.SandboxTmpfsPath+":"+model.SandboxTmpfsOptions(256<<20))
	for name, changed := range map[string]model.AgentLimits{
		"cpus":      {CPUs: 3, MemoryBytes: base.MemoryBytes, Processes: base.Processes, TmpfsBytes: base.TmpfsBytes},
		"memory":    {CPUs: base.CPUs, MemoryBytes: 2 << 30, Processes: base.Processes, TmpfsBytes: base.TmpfsBytes},
		"processes": {CPUs: base.CPUs, MemoryBytes: base.MemoryBytes, Processes: 1024, TmpfsBytes: base.TmpfsBytes},
		"tmpfs":     {CPUs: base.CPUs, MemoryBytes: base.MemoryBytes, Processes: base.Processes},
	} {
		require.NotEqual(t, policy, model.AgentSandboxPolicy(changed), name)
	}
	require.Equal(t, policy, model.AgentSandboxPolicy(base), "a function of the limits alone")
}
