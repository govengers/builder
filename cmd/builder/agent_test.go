package main

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// agentReady serves /api/ready with status on a loopback port and points METRICS_ADDRESS at it.
func agentReady(t *testing.T, status int) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ready", func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(status) })
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	t.Setenv("DATA_DIRECTORY", t.TempDir())
	t.Setenv("METRICS_ADDRESS", server.Listener.Addr().String())
}

// `builder agent probe` exits 0 when the agent's /api/ready answers 200, else 1 with the reason (B101).
func TestTheAgentProbeAsksReady(t *testing.T) {
	agentReady(t, http.StatusOK)
	var output strings.Builder
	require.Equal(t, 0, runAgent([]string{"probe"}, &output))
	require.Empty(t, output.String())

	agentReady(t, http.StatusServiceUnavailable)
	output.Reset()
	require.Equal(t, 1, probeAgent(&output, time.Second))
	require.Contains(t, output.String(), "503 Service Unavailable")

	t.Setenv("METRICS_ADDRESS", "9091")
	output.Reset()
	require.Equal(t, 1, probeAgent(&output, time.Second))
	require.Contains(t, output.String(), `METRICS_ADDRESS "9091"`)
}

// Anything but no argument or `probe` is a usage error, never a second agent.
func TestTheAgentRefusesOtherArguments(t *testing.T) {
	var output strings.Builder
	require.Equal(t, 2, runAgent([]string{"serve"}, &output))
	require.Contains(t, output.String(), "usage: builder agent [probe]")
}

// `builder agent fetch-supervisor` is the agent's internal supervisor of a fetch (B117 (6)), named
// nowhere in the usage; its work is internal/agent/hostshare's tests', which run it as a process
// of its own with the server's lock as its descriptor 3.
func TestTheAgentRunsItsFetchSupervisor(t *testing.T) {
	var output strings.Builder
	require.Equal(t, 126, runAgent([]string{"fetch-supervisor", "--deadline"}, &output), "a bad request reaches the supervisor")
	require.Contains(t, output.String(), "usage: --held <files> --deadline <seconds> -- <command...>")
	output.Reset()
	require.Equal(t, 2, runAgent([]string{"serve"}, &output))
	require.NotContains(t, output.String(), "fetch-supervisor", "internal: not in the usage")
}

// The agent refuses at its start a SANDBOX_TMPFS_MEBIBYTES that does not fit SANDBOX_MEMORY_MEBIBYTES
// (B90); its default fits the default memory.
func TestTheAgentRefusesATmpfsThatDoesNotFitTheSandboxsMemory(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("BUILDER_URL", "https://builder.example.com")
	t.Setenv("BUILDER_AGENT_KEY", "bld_key")
	t.Setenv("AGENT_IMAGE", "example.com/agent:1")
	values, err := loadAgentSettings()
	require.NoError(t, err)
	require.Equal(t, 4096, values.sandboxTmpfsMebibytes)
	t.Setenv("SANDBOX_MEMORY_MEBIBYTES", "1024")
	t.Setenv("SANDBOX_TMPFS_MEBIBYTES", "512")
	_, err = loadAgentSettings()
	require.NoError(t, err, "half of the memory, the edge")
	t.Setenv("SANDBOX_TMPFS_MEBIBYTES", "513")
	_, err = loadAgentSettings()
	require.ErrorContains(t, err, "SANDBOX_TMPFS_MEBIBYTES is 513, SANDBOX_MEMORY_MEBIBYTES 1024")
	t.Setenv("SANDBOX_TMPFS_MEBIBYTES", "0")
	_, err = loadAgentSettings()
	require.NoError(t, err, "0 is no tmpfs")
}

// The agent bounds each project's image caches by CACHE_PROJECT_MAXIMUM_GIBIBYTES, 10 by default,
// and refuses at its start a bound outside 1 to 10240, as the server does (B70, B90).
func TestTheAgentsCacheBoundIsChecked(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("BUILDER_URL", "https://builder.example.com")
	t.Setenv("BUILDER_AGENT_KEY", "bld_key")
	t.Setenv("AGENT_IMAGE", "example.com/agent:1")
	values, err := loadAgentSettings()
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		t.Skip("no architecture a hello can name")
	}
	require.NoError(t, err)
	require.Equal(t, int64(10)<<30, values.cacheProjectMaximumBytes)
	for _, refused := range []string{"0", "10241"} {
		t.Setenv("CACHE_PROJECT_MAXIMUM_GIBIBYTES", refused)
		_, err = loadAgentSettings()
		require.ErrorContains(t, err, "CACHE_PROJECT_MAXIMUM_GIBIBYTES must be 1 to 10240", refused)
	}
	t.Setenv("CACHE_PROJECT_MAXIMUM_GIBIBYTES", "10240")
	values, err = loadAgentSettings()
	require.NoError(t, err, "the edge")
	require.Equal(t, int64(10240)<<30, values.cacheProjectMaximumBytes)
}

// The agent's settings name its architecture from its own GOARCH and both levels, and refuse a level
// Go does not read, the other CPU type's too, before the agent takes its directory (B130).
func TestTheAgentsSettingsNameItsArchitecture(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("BUILDER_URL", "https://builder.example.com")
	t.Setenv("BUILDER_AGENT_KEY", "bld_key")
	t.Setenv("AGENT_IMAGE", "example.com/agent:1")
	values, err := loadAgentSettings()
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		require.Error(t, err, "no architecture a hello can name")
		return
	}
	require.NoError(t, err)
	require.Equal(t, runtime.GOARCH, values.architecture.GoArch)
	for _, setting := range []string{"UNIT_GOAMD64", "UNIT_GOARM64"} {
		t.Setenv(setting, "v99")
		_, err = loadAgentSettings()
		require.ErrorContains(t, err, "the agent's settings", setting)
		t.Setenv(setting, map[string]string{"UNIT_GOAMD64": "v1", "UNIT_GOARM64": "v8.0"}[setting])
	}
}

// The hello names the sandboxes' limits as the agent creates them, the tmpfs among them (B83, B90):
// the leader's policy of the agent's runs reads them.
func TestTheHelloNamesTheSandboxesLimits(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("BUILDER_URL", "https://builder.example.com")
	t.Setenv("BUILDER_AGENT_KEY", "bld_key")
	t.Setenv("AGENT_IMAGE", "example.com/agent:1")
	t.Setenv("SANDBOX_CPUS", "3")
	t.Setenv("SANDBOX_MEMORY_MEBIBYTES", "2048")
	t.Setenv("SANDBOX_PROCESSES", "700")
	t.Setenv("SANDBOX_TMPFS_MEBIBYTES", "512")
	values, err := loadAgentSettings()
	require.NoError(t, err)
	require.Equal(t, protocol.Limits{CPUs: 3, Memory: 2048 << 20, Processes: 700, Tmpfs: 512 << 20}, values.limits())
}

// The registry login is all three settings or none, its registry a bare host.
func TestTheAgentsRegistryLoginIsWholeOrNone(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("BUILDER_URL", "https://builder.example.com")
	t.Setenv("BUILDER_AGENT_KEY", "bld_key")
	t.Setenv("AGENT_IMAGE", "example.com/agent:1")
	// a developer's own login never reaches the test, nor its failures
	for _, setting := range []string{"REGISTRY", "REGISTRY_USER", "REGISTRY_PASSWORD"} {
		t.Setenv(setting, "")
	}
	values, err := loadAgentSettings()
	require.NoError(t, err)
	require.Zero(t, values.login)

	t.Setenv("REGISTRY_PASSWORD", "s3cret-password")
	_, err = loadAgentSettings()
	require.ErrorContains(t, err, "set together or not at all")
	require.NotContains(t, err.Error(), "s3cret")

	t.Setenv("REGISTRY_USER", "puller")
	for _, refused := range []string{"https://registry.example.com", "registry.example.com/", "registry", "registry.example.com/team"} {
		t.Setenv("REGISTRY", refused)
		_, err = loadAgentSettings()
		require.ErrorContains(t, err, "REGISTRY is a host", refused)
	}

	t.Setenv("REGISTRY", "registry.example.com:5000")
	values, err = loadAgentSettings()
	require.NoError(t, err)
	require.Equal(t, "registry.example.com:5000", values.login.Registry)
	require.Equal(t, "puller", values.login.User)
	require.Equal(t, "s3cret-password", values.login.Password.Value())
}

// PROJECTS names the only projects the agent takes; unset or empty is every one, and a text that
// names none stops the start (B158).
func TestTheAgentsProjects(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("BUILDER_URL", "https://builder.example.com")
	t.Setenv("BUILDER_AGENT_KEY", "bld_key")
	t.Setenv("AGENT_IMAGE", "example.com/agent:1")
	t.Setenv("PROJECTS", "")
	values, err := loadAgentSettings()
	require.NoError(t, err)
	require.Empty(t, values.projects)

	t.Setenv("PROJECTS", "first,second")
	values, err = loadAgentSettings()
	require.NoError(t, err)
	require.Equal(t, model.AgentProjects{"first", "second"}, values.host(&agent.HostOptions{}).Projects, "the host gets them")

	t.Setenv("PROJECTS", ",")
	_, err = loadAgentSettings()
	require.ErrorContains(t, err, "PROJECTS")
}

// OBJECTS_FROM is `directory` (the default) or `server` (B134); any other value refuses the start,
// and the server's source takes an http and an https BUILDER_URL.
func TestTheAgentsObjectSource(t *testing.T) { //nolint:paralleltest // t.Setenv
	t.Setenv("BUILDER_URL", "https://builder.example.com")
	t.Setenv("BUILDER_AGENT_KEY", "bld_key")
	t.Setenv("AGENT_IMAGE", "example.com/agent:1")
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		t.Skip("no architecture a hello can name")
	}
	values, err := loadAgentSettings()
	require.NoError(t, err)
	require.Equal(t, objectsDirectory, values.objectsFrom)

	t.Setenv("OBJECTS_FROM", "git")
	_, err = loadAgentSettings()
	require.ErrorContains(t, err, `OBJECTS_FROM is "git"`)

	t.Setenv("OBJECTS_FROM", "server")
	for _, address := range []string{"https://builder.example.com", "http://builder.example.com:8080/base"} {
		t.Setenv("BUILDER_URL", address)
		values, err = loadAgentSettings()
		require.NoError(t, err)
		home := t.TempDir()
		values.dataDirectory = home
		_, err = objectStore(filepath.Join(home, "home"), values, prometheus.NewRegistry())
		require.NoError(t, err, address)
	}
}
