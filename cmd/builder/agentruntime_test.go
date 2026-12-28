package main

import (
	"io"
	"os"
	"strings"
	"testing"

	"github.com/govengers/config/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/govengers/builder/internal/agent/execute"
)

// inCluster is the environment of an agent with RUNTIME=kubernetes.
func inCluster(t *testing.T) {
	t.Helper()
	for name, value := range map[string]string{
		"BUILDER_URL": "https://builder.example.com", "BUILDER_AGENT_KEY": "bld_key", "AGENT_IMAGE": "registry.example.com/agent:1",
		"RUNTIME": "kubernetes", "AGENT_NODE": "node-1", "AGENT_CLAIM": "data-agent-0", "AGENT_POD_NAME": "agent-0", "AGENT_POD_UID": "1",
		"REGISTRY": "", "REGISTRY_USER": "", "REGISTRY_PASSWORD": "", // not the developer's own
	} {
		t.Setenv(name, value)
	}
	for _, name := range dockerSettings {
		t.Setenv(name, "") // restored at the test's end
		require.NoError(t, os.Unsetenv(name))
	}
}

// RUNTIME is docker by default; kubernetes takes its own settings and none of Docker's (B156).
func TestTheAgentsRuntimeSettings(t *testing.T) { //nolint:paralleltest // t.Setenv
	inCluster(t)
	values, err := loadAgentSettings()
	require.NoError(t, err)
	printed := printedSettings(t)
	require.Contains(t, printed, "BUILDER_URL", "one table of every setting")
	require.Contains(t, printed, "AGENT_CLAIM")
	require.NotContains(t, printed, "bld_key")
	owner := values.cluster.owner()
	require.True(t, *owner.Controller, "a drain refuses a pod that declares no controller")
	require.Equal(t, "agent-0", owner.Name)
	sandboxes := kubernetesRuntime(values, clusterPlace{client: fake.NewClientset(), namespace: "agents", nameservers: []string{"10.96.0.10"}},
		prometheus.NewRegistry(), nil)
	require.Equal(t, execute.RunnersWord{}, sandboxes.evidence)
	require.Nil(t, sandboxes.cgroups)
	runtime, err := sandboxes.client("instance-1")
	require.NoError(t, err)
	require.NoError(t, runtime.Close())

	for _, name := range dockerSettings {
		t.Setenv(name, "/anywhere")
		_, err = loadAgentSettings()
		require.ErrorContains(t, err, name+" is set, which RUNTIME=kubernetes does not read")
		require.NoError(t, os.Unsetenv(name))
	}
	t.Setenv("REGISTRY", "registry.example.com")
	_, err = loadAgentSettings()
	require.ErrorContains(t, err, "set together or not at all")
	t.Setenv("REGISTRY", "")
	t.Setenv("AGENT_CLAIM", "")
	_, err = loadAgentSettings()
	require.ErrorContains(t, err, "AGENT_CLAIM")
	t.Setenv("RUNTIME", "podman")
	_, err = loadAgentSettings()
	require.ErrorContains(t, err, `RUNTIME is "podman", not docker or kubernetes`)
}

// A sandbox's pod requests a tenth of a processor, or what SANDBOX_CPU_REQUEST says, up to its
// limit SANDBOX_CPUS; the agent does not start with another value.
func TestTheAgentsSandboxCPURequest(t *testing.T) { //nolint:paralleltest // t.Setenv
	inCluster(t)
	t.Setenv("SANDBOX_CPUS", "4")
	requested := func() float64 {
		values, err := loadAgentSettings()
		require.NoError(t, err)
		return sandboxPodOptions(values, clusterPlace{}, "instance-1").CPURequest
	}
	t.Setenv("SANDBOX_CPU_REQUEST", "") // restored at the test's end
	require.NoError(t, os.Unsetenv("SANDBOX_CPU_REQUEST"))
	require.InDelta(t, 0.1, requested(), 0)
	for set, want := range map[string]float64{"0.001": 0.001, "1": 1, "2.5": 2.5, "4": 4} {
		t.Setenv("SANDBOX_CPU_REQUEST", set)
		require.InDelta(t, want, requested(), 0, set)
	}
	require.Contains(t, printedSettings(t), "SANDBOX_CPU_REQUEST")
	for _, refused := range []string{"0", "-1", "0.0009", "4.001", "NaN", "+Inf", "500m"} {
		t.Setenv("SANDBOX_CPU_REQUEST", refused)
		_, err := loadAgentSettings()
		require.ErrorContains(t, err, `SANDBOX_CPU_REQUEST is "`+refused+`", not a number from 0.001 to SANDBOX_CPUS (4)`)
	}
}

// printedSettings is what the agent's start prints of its settings.
func printedSettings(t *testing.T) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	require.NoError(t, err)
	stdout := os.Stdout
	os.Stdout = writer
	defer func() { os.Stdout = stdout }()
	config.Print()
	require.NoError(t, writer.Close())
	printed, err := io.ReadAll(reader)
	require.NoError(t, err)
	return string(printed)
}

// The sandboxes ask the DNS the agent's own pod asks, and nothing else of its resolver.
func TestNameserversOfAResolvConf(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{"10.96.0.10", "fd00::a"},
		nameserversOf("search agents.svc.cluster.local example.com\nnameserver 10.96.0.10\n# nameserver 192.0.2.1\nnameserver fd00::a\noptions ndots:5\n"))
	require.Len(t, nameserversOf(strings.Repeat("nameserver 192.0.2.1\n", 4)), maximumNameservers)
	require.Empty(t, nameserversOf("search example.com\n"))
}
