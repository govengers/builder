package model

import (
	"cmp"
	"strconv"
)

// The runtimes an agent makes its sandboxes with (B150).
const (
	RuntimeDocker     = "docker"
	RuntimeKubernetes = "kubernetes"
)

// AgentRuntimes are the runtimes a hello may name.
var AgentRuntimes = []string{RuntimeDocker, RuntimeKubernetes}

// AgentRuntime is the runtime of a hello that named declared: one that named none runs Docker.
func AgentRuntime(declared string) string { return cmp.Or(declared, RuntimeDocker) }

// The fixed settings of an agent's sandbox (B70, B87, B90): the user the sandboxes run as, the
// runner as the container's entrypoint, the capabilities dropped and the security options. The
// agent's engine creates every sandbox from them, and AgentSandboxPolicy names them: one source.
const AgentSandboxUser = "1000:1000"

// AgentSandboxEntrypoint is the runner, the agent's own binary mounted read-only (B87).
func AgentSandboxEntrypoint() []string { return []string{"/opt/builder/builder", "runner"} }

// AgentSandboxCapabilitiesDropped are the capabilities every agent's sandbox drops.
func AgentSandboxCapabilitiesDropped() []string { return []string{"ALL"} }

// AgentSandboxSecurityOptions are the security options of every agent's sandbox.
func AgentSandboxSecurityOptions() []string { return []string{"no-new-privileges"} }

// AgentSandboxPolicy is everything of an agent's sandbox that is the same for every run on that
// agent and can change a verdict (B70, B74, B90, B130): the agent's version and architecture with
// its level, its runtime when it is not Docker (B150), its limits as its hello names them, and the agent executor's fixed settings, the very
// values its engine creates every sandbox from (SandboxEnvironment among them). It is an agent
// run's ExecutionPolicy.Sandbox (B83); M1's sandbox has its own (the server's docker flags), so the
// two never answer each other.
func AgentSandboxPolicy(agent AgentConnection) []string {
	limits := agent.Limits
	policy := []string{
		"executor=agent", "version=" + agent.Version, "goarch=" + agent.GoArch, "golevel=" + agent.GoLevel,
		"user=" + AgentSandboxUser, "cpus=" + strconv.FormatFloat(limits.CPUs, 'g', -1, 64),
		"memory=" + strconv.FormatInt(limits.MemoryBytes, 10), "memory-swap=" + strconv.FormatInt(limits.MemoryBytes, 10),
		"pids-limit=" + strconv.Itoa(limits.Processes),
	}
	for _, part := range AgentSandboxEntrypoint() {
		policy = append(policy, "entrypoint="+part)
	}
	for _, capability := range AgentSandboxCapabilitiesDropped() {
		policy = append(policy, "cap-drop="+capability)
	}
	for _, option := range AgentSandboxSecurityOptions() {
		policy = append(policy, "security-opt="+option)
	}
	if limits.TmpfsBytes > 0 {
		policy = append(policy, "tmpfs="+SandboxTmpfsPath+":"+SandboxTmpfsOptions(limits.TmpfsBytes))
	}
	for _, variable := range SandboxEnvironment() {
		policy = append(policy, "env="+variable)
	}
	// Docker is not named: a fingerprint of before runtimes keeps answering.
	if runtime := AgentRuntime(agent.Runtime); runtime != RuntimeDocker {
		policy = append(policy, "runtime="+runtime)
	}
	return policy
}
