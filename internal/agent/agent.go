// Package agent is `builder agent` (design B80): the one process on a host that holds the
// container runtime's socket and runs the sandboxes the leading server assigns over the agent
// socket (B82 to B86). This file is its life: its directory `<data>/agent` with the lock that
// admits one agent per data directory, its instance and session (B82), and its internal listener
// with `/metrics`, `/api/health` and `/api/ready` (B101, LAY-004).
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

// MetricsRoute is the agent's metrics on its internal listener (B101), beside telemetry's
// health.LivenessRoute and health.ReadinessRoute, which `builder agent probe` asks (LAY-004).
const MetricsRoute = "/metrics"

// The agent's files in its directory (B82).
const (
	directoryName = "agent"
	lockFile      = "lock"
	instanceFile  = "instance-id"
)

// shutdownTimeout bounds the drain of the internal listener at the agent's stop.
const shutdownTimeout = 5 * time.Second

// Options are the agent's dependencies; every field is required but Checks and Start.
// DataDirectory is the absolute shared root of B80, of which the agent owns `agent/`.
// MetricsListener serves the internal routes; Registry is the agent's own registry (MET-002).
// Checks decide readiness (B101: the socket up, the runtime answering, no leftover held), each by
// its name in /api/ready's body. Start runs, once the agent holds its directory, what the agent
// does as who it is (Host), until its context ends; its error ends the agent.
type Options struct {
	DataDirectory   string
	MetricsListener net.Listener
	Registry        *prometheus.Registry
	Emitter         wideevent.Emitter
	Version         string
	Checks          map[string]health.Check
	Start           func(ctx context.Context, identity Identity) error
}

// Identity is who an agent process is (B82): its instance, written once into its directory, the
// label of its containers (B90), and its session, new at every start.
type Identity struct {
	Instance uuid.UUID
	Session  uuid.UUID
}

// Agent is one agent process.
type Agent struct {
	directory string
	listener  net.Listener
	registry  *prometheus.Registry
	emitter   wideevent.Emitter
	version   string
	health    *health.Health
	start     func(ctx context.Context, identity Identity) error
	// release releases the data directory's lock: Held.Unlock, but a failing one in the tests of
	// a release that failed.
	release func(*datadir.Held) error
}

// New checks the options.
func New(options *Options) (*Agent, error) {
	if options == nil || !filepath.IsAbs(options.DataDirectory) || options.MetricsListener == nil || options.Registry == nil ||
		options.Emitter == nil || options.Version == "" {
		return nil, errors.New("agent: an absolute DataDirectory, the MetricsListener, the Registry, the Emitter and the Version are required")
	}
	emitter := options.Emitter
	probes, err := health.New(&health.Options{Checks: options.Checks, OnCheckFailure: func(name string, err error) {
		// an unready agent says why (LAY-004), as the server does; the body says only the check's status
		we := wideevent.Begin(emitter, "health.check")
		we.String("health.check", name).Failure(err)
		we.Emit()
	}})
	if err != nil {
		return nil, fmt.Errorf("agent: %w", err)
	}
	return &Agent{
		directory: filepath.Join(options.DataDirectory, directoryName), listener: options.MetricsListener, registry: options.Registry,
		emitter: options.Emitter, version: options.Version, health: probes, start: options.Start, release: (*datadir.Held).Unlock,
	}, nil
}

// Run serves the internal listener at once, so liveness answers while the agent waits as a
// standby for its directory's lock, then takes the lock and its identity and runs Start, until
// ctx ends (nil, a standby's stop among it), the listener fails or Start fails (their error,
// LAY-003). The lock is held until Run returns: an agent without its listener gives the directory
// to a standby.
func (a *Agent) Run(ctx context.Context) error {
	served := a.serve()
	starting, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	established := make(chan establishment, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				established <- establishment{err: fmt.Errorf("agent: the start panicked: %v", recovered)}
			}
		}()
		established <- a.establish(starting)
	}()
	var started establishment
	select {
	case started = <-established:
	case err := <-served.ended:
		failed := fmt.Errorf("agent: the internal listener: %w", err)
		cancel(failed) // the lock's wait ends with the start, which says why
		if started = <-established; started.unlock != nil {
			started.unlock()
		}
		return failed
	}
	if started.err != nil {
		if errors.Is(started.err, errStopped) {
			return a.stop(served)
		}
		return errors.Join(started.err, a.stop(served))
	}
	defer started.unlock()
	return a.runStarted(ctx, started.identity, served)
}

// runStarted runs Start as identity until ctx ends, the listener fails or Start fails.
func (a *Agent) runStarted(ctx context.Context, identity Identity, served *listening) error {
	running, cancel := context.WithCancel(ctx)
	defer cancel()
	ran := make(chan error, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				ran <- fmt.Errorf("agent: panicked: %v", recovered)
			}
		}()
		if a.start == nil {
			<-running.Done()
			ran <- nil
			return
		}
		ran <- a.start(running, identity)
	}()
	select {
	case <-ctx.Done():
		cancel()
		return errors.Join(ignoreStopped(<-ran), a.stop(served))
	case err := <-served.ended:
		cancel()
		return errors.Join(fmt.Errorf("agent: the internal listener: %w", err), ignoreStopped(<-ran))
	case err := <-ran:
		switch {
		case ctx.Err() != nil: // the stop came as Start returned
			return errors.Join(ignoreStopped(err), a.stop(served))
		case errors.Is(err, errDrained):
			return a.stop(served)
		case err == nil:
			err = errors.New("agent: its work ended before its stop")
		default:
			err = fmt.Errorf("agent: %w", err)
		}
		return errors.Join(err, a.stop(served))
	}
}

// ignoreStopped is err unless it is how a stopped or drained Start ends.
func ignoreStopped(err error) error {
	if errors.Is(err, errDrained) {
		return nil
	}
	return ignoreCanceled(err)
}

// ignoreCanceled is err unless it is the cancel of the agent's stop.
func ignoreCanceled(err error) error {
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// establishment is how the start ended: who the agent is and the release of the lock, or why it
// did not start.
type establishment struct {
	identity Identity
	unlock   func()
	err      error
}

// errStopped is a start that its context ended while it waited for the lock: a standby's stop.
var errStopped = errors.New("agent: stopped while it waited for the data directory")

// serve starts the internal listener with /metrics, /api/health and /api/ready (LAY-004), and
// answers the server's end.
func (a *Agent) serve() *listening {
	server, err := telemetry.NewMetricsServer(&telemetry.MetricsServerOptions{Registry: a.registry})
	served := &listening{server: server, ended: make(chan error, 1)}
	if err != nil {
		served.ended <- err
		return served
	}
	routes := http.NewServeMux()
	routes.Handle("GET "+MetricsRoute, server.Handler)
	routes.Handle("GET "+health.LivenessRoute, a.health.LivenessHandler())
	routes.Handle("GET "+health.ReadinessRoute, a.health.ReadinessHandler())
	server.Handler = routes
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				served.ended <- fmt.Errorf("the internal listener panicked: %v", recovered)
			}
		}()
		served.ended <- server.Serve(a.listener)
	}()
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
// answers them with the release of the lock. A wait its context ended is a stop, unless the
// context's cause says the listener failed.
func (a *Agent) establish(ctx context.Context) establishment {
	we := wideevent.Begin(a.emitter, "startup.agent")
	defer we.Emit()
	we.String("agent.directory", a.directory).String("agent.version", a.version)
	lock, err := datadir.Lock(ctx, a.directory, lockFile, func(path string) {
		waiting := wideevent.Begin(a.emitter, "startup.agent_lock")
		waiting.String("agent_lock.file", path).String("agent_lock.state", "another builder agent uses the data directory; waiting for it to end").Success()
		waiting.Emit()
	})
	if err != nil && ctx.Err() != nil && errors.Is(context.Cause(ctx), context.Canceled) {
		we.String("agent.state", "stopped while it waited for the data directory").Success()
		return establishment{err: errStopped}
	}
	if err != nil {
		we.Failure(errors.Join(context.Cause(ctx), err))
		return establishment{err: err}
	}
	instance, err := datadir.ID(a.directory, instanceFile, func(path string) {
		we.String("agent.instance_file", path).Bool("degraded", true).Err("agent.instance_error", errors.New("the instance id file holds no id; a new one replaces it"))
	})
	if err != nil {
		if unlockError := a.release(lock); unlockError != nil { // the id is the error to report
			// The event ends in the id's failure, not degraded; it says what comes of the lock.
			we.Err("agent.unlock_error", unlockError).String("agent.unlock_fallback", unlockFallback)
		}
		we.Failure(err)
		return establishment{err: err}
	}
	identity := Identity{Instance: instance, Session: uuid.New()}
	we.UUID("agent.instance", identity.Instance).UUID("agent.session", identity.Session).Success()
	return establishment{identity: identity, unlock: func() { a.unlock(lock) }}
}

// unlock releases the data directory's lock; a release that failed is told on an event of its
// own, degraded: the establishment's event went out long before.
func (a *Agent) unlock(lock *datadir.Held) {
	if err := a.release(lock); err != nil {
		we := wideevent.Begin(a.emitter, "agent.unlock")
		we.Err("agent.unlock_error", err).Bool("degraded", true).String("agent.unlock_fallback", unlockFallback).Success()
		we.Emit()
	}
}

// unlockFallback is what comes of a lock whose release failed (LOG-002): the kernel releases it
// with the process's last descriptor of the file.
const unlockFallback = "the lock goes with the process's end"
