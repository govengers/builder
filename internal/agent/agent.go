// Package agent is `builder agent` (design B80): the one process on a host that holds the
// container runtime's socket and runs the sandboxes the leading server assigns over the agent
// socket (B82 to B86). This file is its life: its directory `<data>/agent` with the lock that
// admits one agent per data directory, its instance and session (B82), and its internal listener
// with `/metrics`, `/health` and `/ready` (B101).
package agent

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/datadir"
)

// The agent's routes on its internal listener (B101): `builder agent probe` asks ReadyRoute.
const (
	MetricsRoute = "/metrics"
	HealthRoute  = "/health"
	ReadyRoute   = "/ready"
)

// The agent's files in its directory (B82).
const (
	directoryName = "agent"
	lockFile      = "lock"
	instanceFile  = "instance-id"
)

// shutdownTimeout bounds the drain of the internal listener at the agent's stop.
const shutdownTimeout = 5 * time.Second

// Options are the agent's dependencies; every field is required but Checks. DataDirectory is the
// absolute shared root of B80, of which the agent owns `agent/`. MetricsListener serves the
// internal routes; Registry is the agent's own registry (MET-002). Checks decide readiness (B101:
// the socket up, the runtime answering, no leftover held), each by its name in /ready's body.
type Options struct {
	DataDirectory   string
	MetricsListener net.Listener
	Registry        *prometheus.Registry
	Emitter         wideevent.Emitter
	Version         string
	Checks          map[string]health.Check
}

// Agent is one agent process.
type Agent struct {
	directory string
	listener  net.Listener
	registry  *prometheus.Registry
	emitter   wideevent.Emitter
	version   string
	health    *health.Health
}

// New checks the options.
func New(options *Options) (*Agent, error) {
	if options == nil || !filepath.IsAbs(options.DataDirectory) || options.MetricsListener == nil || options.Registry == nil ||
		options.Emitter == nil || options.Version == "" {
		return nil, errors.New("agent: an absolute DataDirectory, the MetricsListener, the Registry, the Emitter and the Version are required")
	}
	probes, err := health.New(&health.Options{Checks: options.Checks})
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}
	return &Agent{
		directory: filepath.Join(options.DataDirectory, directoryName), listener: options.MetricsListener, registry: options.Registry,
		emitter: options.Emitter, version: options.Version, health: probes,
	}, nil
}

// Run serves the internal listener at once, so liveness answers while the agent waits as a
// standby for its directory's lock, then takes the lock and its identity, and serves until ctx
// ends. The lock is held until Run returns.
func (a *Agent) Run(ctx context.Context) error {
	served := a.serve()
	unlock, err := a.establish(ctx)
	if err == nil {
		defer unlock()
		<-ctx.Done()
	}
	return errors.Join(err, a.stop(served))
}

// serve starts the internal listener with /metrics, /health and /ready, and answers the
// server's end.
func (a *Agent) serve() *listening {
	server, err := telemetry.NewMetricsServer(&telemetry.MetricsServerOptions{Registry: a.registry})
	served := &listening{server: server, ended: make(chan error, 1)}
	if err != nil {
		served.ended <- err
		return served
	}
	routes := http.NewServeMux()
	routes.Handle("GET "+MetricsRoute, server.Handler)
	routes.Handle("GET "+HealthRoute, a.health.LivenessHandler())
	routes.Handle("GET "+ReadyRoute, a.health.ReadinessHandler())
	server.Handler = routes
	go func() { served.ended <- server.Serve(a.listener) }()
	return served
}

// listening is the internal listener's server and its end.
type listening struct {
	server *http.Server
	ended  chan error
}

// stop drains the internal listener within shutdownTimeout.
func (a *Agent) stop(served *listening) error {
	if served.server == nil {
		return <-served.ended
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	err := served.server.Shutdown(ctx)
	if ended := <-served.ended; !errors.Is(ended, http.ErrServerClosed) {
		err = errors.Join(err, ended)
	}
	return err
}

// establish takes the directory's lock, waiting as a standby while another agent holds it, then
// who the process is (B82): its instance, written once into its directory, the label of its
// containers (B90), and its session, new at every start; all on the wide event startup.agent. It
// answers the release of the lock.
func (a *Agent) establish(ctx context.Context) (func(), error) {
	we := wideevent.Begin(a.emitter, "startup.agent")
	defer we.Emit()
	we.String("agent.directory", a.directory).String("agent.version", a.version)
	lock, err := datadir.Lock(ctx, a.directory, lockFile, func(path string) {
		waiting := wideevent.Begin(a.emitter, "startup.agent_lock")
		waiting.String("agent_lock.file", path).String("agent_lock.state", "another builder agent uses the data directory; waiting for it to end").Success()
		waiting.Emit()
	})
	if err != nil {
		we.Failure(err)
		return nil, err
	}
	instance, err := datadir.ID(a.directory, instanceFile, func(path string) {
		we.String("agent.instance_file", path).Bool("degraded", true).Err("agent.instance_error", errors.New("the instance id file holds no id; a new one replaces it"))
	})
	if err != nil {
		_ = lock.Close() // the id is the error to report
		we.Failure(err)
		return nil, err
	}
	we.UUID("agent.instance", instance).UUID("agent.session", uuid.New()).Success()
	return func() { _ = lock.Close() }, nil
}
