//go:build e2e

package e2e

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// The built server without EXECUTION executes with the agents (W8g): it starts and leads with no
// usable container runtime, is ready, says that the default chose (degraded), exports
// builder_execution{mode="agent"}, completes its housekeeping passes, and a pushed run waits queued
// for an agent.
func TestTheServerWithoutExecutionRunsWithTheAgentsAndNoRuntime(t *testing.T) {
	t.Parallel()
	server := startWith(t, launch{
		database: maintained.Database(t), data: t.TempDir(), until: "startup.lead",
		without: []string{"EXECUTION"}, environment: []string{"DOCKER_BINARY=/nonexistent/docker"},
	})
	said := server.events.await(t, 30*time.Second, func(event map[string]any) bool { return event["name"] == "startup.execution" })
	require.Equal(t, map[string]any{"mode": "agent", "defaulted": true}, said["execution"])
	require.Equal(t, true, said["degraded"])

	ready, err := http.Get(server.serverURL + "/api/ready") //nolint:noctx // a test's one call
	require.NoError(t, err)
	require.NoError(t, ready.Body.Close())
	require.Equal(t, http.StatusOK, ready.StatusCode)
	metrics, err := http.Get(server.metricsURL) //nolint:noctx // a test's one call
	require.NoError(t, err)
	exported, err := io.ReadAll(metrics.Body)
	require.NoError(t, err)
	require.NoError(t, metrics.Body.Close())
	require.Contains(t, string(exported), `builder_execution{mode="agent"} 1`)
	require.NotContains(t, string(exported), "builder_runtime_memory_kills_reported", "no runtime was asked")

	pass := server.events.await(t, 30*time.Second, func(event map[string]any) bool {
		housekeeping, found := event["housekeeping"].(map[string]any)
		return found && housekeeping["result"] != nil
	})
	require.Equal(t, "completed", pass["housekeeping"].(map[string]any)["result"])

	admin := server.client(t, adminKey)
	_, err = admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "echo ok"),
	}}, nil)
	require.NoError(t, err)
	requested := server.submit(t, admin, "check")
	// the conditions read without require: a look still running when the wait ends must not fail the test
	queued := func() bool {
		run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
		return err == nil && run.State == "queued"
	}
	require.Eventually(t, queued, 30*time.Second, 50*time.Millisecond)
	time.Sleep(time.Second) // no agent: nothing takes it
	run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: requested.ID})
	require.NoError(t, err)
	require.Equal(t, api.RunState("queued"), run.State, "no agent: it waits")
	require.False(t, strings.Contains(server.events.text(), `"startup.runtime"`), "no engine report")
}

// The suite's server executes the runs itself (EXECUTION=server): an agent's hello is refused
// with 4410 and no agent is recorded, so an agent started beside it says why it gets no run (W8g).
func TestAServerThatExecutesItselfRefusesAnAgentsHello(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	issued, err := admin.CreateKey(t.Context(), api.CreateKeyRequest{Name: "agent-1", Role: api.RoleAgent}, nil)
	require.NoError(t, err)
	dialer := websocket.Dialer{Subprotocols: []string{protocol.Subprotocol}, HandshakeTimeout: 10 * time.Second}
	address := "ws" + strings.TrimPrefix(server.serverURL, "http") + protocol.Route
	connection, response, err := dialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + issued.Key}})
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	t.Cleanup(func() { _ = connection.Close() })
	require.NoError(t, connection.WriteJSON(testapplication.NewHello()))
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(10*time.Second)))
	_, _, err = connection.ReadMessage()
	var closed *websocket.CloseError
	require.True(t, errors.As(err, &closed), "closed, no welcome: %v", err)
	require.Equal(t, protocol.CloseServerExecutes, closed.Code)
	agents, err := admin.GetAgents(t.Context())
	require.NoError(t, err)
	require.Empty(t, agents.Items, "no connection was recorded")
}
