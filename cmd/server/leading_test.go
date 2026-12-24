package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// A standby is not the leader: it closes an agent's dial with 4503 (B81, B82), so the agent
// counts it as a loss and dials again.
func TestAStandbyClosesAnAgentsDialWith4503(t *testing.T) {
	t.Parallel()
	probes, err := health.New(&health.Options{Checks: map[string]health.Check{}})
	require.NoError(t, err)
	standby := httptest.NewServer(standbyHandler(probes))
	defer standby.Close()
	dialer := websocket.Dialer{Subprotocols: []string{protocol.Subprotocol}}
	connection, response, err := dialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(standby.URL, "http")+controller.AgentSocketRoute, nil)
	require.NoError(t, err)
	_ = response.Body.Close()
	defer func() { _ = connection.Close() }()
	_, _, err = connection.ReadMessage()
	var closed *websocket.CloseError
	require.True(t, errors.As(err, &closed), "%v", err)
	require.Equal(t, protocol.CloseNotLeader, closed.Code)
}

// A standby's failing readiness is normal and no error line; a server's real one is.
func TestAStandbysUnreadinessIsNoError(t *testing.T) {
	t.Parallel()
	for level, cause := range map[string]error{"warn": errStandby, "error": errors.New("the database is gone")} {
		var written bytes.Buffer
		recordUnready(wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: server.NewRefusalLevels(&written)}))("database", cause)
		var event struct{ Level, Error string }
		require.NoError(t, json.Unmarshal(written.Bytes(), &event))
		require.Equal(t, level, event.Level, cause)
		require.Equal(t, cause.Error(), event.Error)
	}
}

// STANDBYS and the grace reach the agents' hub, whose welcome tells the fence (B85).
func TestStandbysReachTheAgentsHub(t *testing.T) {
	t.Parallel()
	for name, expected := range map[string]struct {
		standbys bool
		fence    time.Duration
	}{"with standbys": {true, 120 * time.Second}, "without": {false, 0}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			values := &configuration{agentGraceSeconds: 150, standbys: expected.standbys}
			values.execution.workspaceMaximumFiles, values.execution.workspaceMaximumMebibytes = 1, 1
			registry := prometheus.NewRegistry()
			metrics, err := leadership.NewMetrics(registry, server.Namespace)
			require.NoError(t, err)
			options := values.applicationOptions()
			options.Emitter, options.Metrics = wideevent.EmitterFunc(func(*wideevent.Event) {}), registry
			options.Leader, err = leadership.New(&leadership.Options{
				DatabaseURL: "postgres://builder@db.example.com/builder", Installation: uuid.New(), Migrate: database.MigrateSession,
				Repository: repository.NewLeadershipRepository(), Emitter: options.Emitter, Metrics: metrics,
			})
			require.NoError(t, err)
			options.Pool, err = pgxpool.New(t.Context(), "postgres://builder@db.example.com/builder") // opens no connection
			require.NoError(t, err)
			defer options.Pool.Close()
			wired := &services{
				agentRecords: &repository.AgentRepository{}, keyRecords: &repository.KeyRepository{},
				projectRecords: &repository.ProjectRepository{}, keys: &service.KeyService{},
			}

			_, err = newAgents(options, wired, func(error) {})

			require.NoError(t, err)
			require.Equal(t, 150*time.Second, wired.agents.Grace())
			require.Equal(t, expected.fence, wired.agents.Fence())

			// The leadership's own changes reach the hub, not only the hooks' turns.
			hooks := (&application{agents: wired.agents}).leadershipHooks()
			for hook, method := range map[*func()]string{&hooks.Withdrawn: "Paused", &hooks.Restored: "Restored"} {
				require.NotNil(t, *hook, method)
				require.Contains(t, runtime.FuncForPC(reflect.ValueOf(*hook).Pointer()).Name(), "(*AgentHub)."+method)
			}
		})
	}
}

// A server among standbys is ready when it leads, paused or not, or is warm (B164);
// /api/ready goes on meaning that it leads.
func TestAServerIsStandbyReadyWhenItLeadsOrIsWarm(t *testing.T) {
	t.Parallel()
	probes, err := health.New(&health.Options{Checks: map[string]health.Check{
		"leadership": func(context.Context) error { return errStandby },
	}})
	require.NoError(t, err)
	waiting := &front{health: probes}
	standby := standbyHandler(probes)
	waiting.handler.Store(&standby)
	status := func(route string) int {
		recorded := httptest.NewRecorder()
		waiting.ServeHTTP(recorded, httptest.NewRequestWithContext(t.Context(), http.MethodGet, route, nil))
		return recorded.Code
	}

	require.Equal(t, http.StatusServiceUnavailable, status(standbyRoute), "a server that is not warm")
	couldLead := func() error { return nil }
	waiting.couldLead.Store(&couldLead)
	require.Equal(t, http.StatusOK, status(standbyRoute), "a warm standby")
	require.Equal(t, http.StatusServiceUnavailable, status(health.ReadinessRoute))
	require.Equal(t, http.StatusOK, status(health.LivenessRoute))

	couldLead = func() error { return errStandby }
	require.Equal(t, http.StatusServiceUnavailable, status(standbyRoute), "a standby that could not take over")
	waiting.current.Store(&application{})
	require.Equal(t, http.StatusOK, status(standbyRoute), "a leader")

	require.NoError(t, drainer{health: waiting, wait: wait}.drain(t.Context(), shutdown(func() {}), nil))
	require.Equal(t, http.StatusServiceUnavailable, status(standbyRoute), "a draining server")
	require.Equal(t, http.StatusServiceUnavailable, status(health.ReadinessRoute))

	// among standbys every such refusal says when to come again; liveness is none
	waiting.standbys, waiting.unavailable = true, unavailableHandler(probes)
	retryAfter := func(route string) string {
		recorded := httptest.NewRecorder()
		waiting.ServeHTTP(recorded, httptest.NewRequestWithContext(t.Context(), http.MethodGet, route, nil))
		return recorded.Header().Get("Retry-After")
	}
	for _, route := range []string{standbyRoute, health.ReadinessRoute, "/api/v1/runs"} {
		require.Equal(t, retryAfterSeconds, retryAfter(route), route)
	}
	require.Empty(t, retryAfter(health.LivenessRoute))
}

// shutdown is an httpServer that only says when it is shut down.
type shutdown func()

func (s shutdown) Shutdown(context.Context) error {
	s()
	return nil
}

func (s shutdown) Close() error { return nil }
