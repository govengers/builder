package model

import (
	"strconv"
)

// AgentSandboxPolicy is every setting of an agent's sandbox that is the same for every run on that
// agent (B70, B90): its limits as the agent's hello names them and the agent executor's fixed
// settings (the user, the runner as its entrypoint, the hardening, SandboxEnvironment). It is an
// agent run's ExecutionPolicy.Sandbox (B74, B83); M1's sandbox has its own (the server's docker
// flags), so the two never answer each other.
func AgentSandboxPolicy(limits AgentLimits) []string {
	policy := []string{
		"executor=agent", "user=1000:1000", "entrypoint=/opt/builder/builder runner", "cap-drop=ALL", "no-new-privileges",
		"cpus=" + strconv.FormatFloat(limits.CPUs, 'g', -1, 64),
		"memory=" + strconv.FormatInt(limits.MemoryBytes, 10), "memory-swap=" + strconv.FormatInt(limits.MemoryBytes, 10),
		"pids-limit=" + strconv.Itoa(limits.Processes),
	}
	if limits.TmpfsBytes > 0 {
		policy = append(policy, "tmpfs="+SandboxTmpfsPath+":"+SandboxTmpfsOptions(limits.TmpfsBytes))
	}
	for _, variable := range SandboxEnvironment() {
		policy = append(policy, "env="+variable)
	}
	return policy
}
