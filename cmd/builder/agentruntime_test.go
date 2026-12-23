package main

import (
	"os"
	"testing"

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
	} {
		t.Setenv(name, value)
	}
	for _, name := range dockerSettings {
		t.Setenv(name, "") // restored at the test's end
		require.NoError(t, os.Unsetenv(name))
	}
}

// RUNTIME is docker by default; kubernetes takes its own settings and none of Docker's (B152).
func TestTheAgentsRuntimeSettings(t *testing.T) { //nolint:paralleltest // t.Setenv
	inCluster(t)
	values, err := loadAgentSettings()
	require.NoError(t, err)
	sandboxes := kubernetesRuntime(values, fake.NewClientset(), "agents", prometheus.NewRegistry())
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
