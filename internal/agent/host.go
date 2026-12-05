package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/moby/moby/api/types/events"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/socket"
)

// HostOptions are what the agent runs as who it is: its connection to the server and to the
// container runtime (B80, B82); every field is required but Rhythm. ServerURL is BUILDER_URL, Key
// BUILDER_AGENT_KEY, DockerSocket DOCKER_SOCKET; Runs and Limits are what the hello offers
// (RUNS_AT_ONCE, SANDBOX_*).
type HostOptions struct {
	ServerURL    string
	Key          string
	DockerSocket string
	Runs         int
	Limits       protocol.Limits
	Version      string
	Emitter      wideevent.Emitter
	Registerer   prometheus.Registerer
	Namespace    string
	// Rhythm is the socket's timing, zero for B82's and B85's.
	Rhythm socket.Rhythm
}

// Host is the agent's work as who it is: the socket to the leading server and the runtime's
// client with its event stream. Executions come with W8e's state machine and W8f.
type Host struct {
	options HostOptions
	socket  atomic.Pointer[socket.Socket]
	engine  atomic.Pointer[engine.Engine]
}

// NewHost checks the options.
func NewHost(options *HostOptions) (*Host, error) {
	if options == nil || options.ServerURL == "" || options.Key == "" || options.DockerSocket == "" || options.Runs < 0 ||
		options.Limits.CPUs <= 0 || options.Limits.Memory <= 0 || options.Limits.Processes <= 0 || options.Version == "" ||
		options.Emitter == nil || options.Registerer == nil {
		return nil, errors.New("agent: the ServerURL, the Key, the DockerSocket, Runs, positive Limits, the Version, the Emitter and the Registerer are required")
	}
	if _, err := socket.URL(options.ServerURL); err != nil {
		return nil, fmt.Errorf("agent: %w", err) // before the lock: a typo takes no directory
	}
	return &Host{options: *options}, nil
}

// errNotStarted is a readiness asked before the agent holds its directory.
var errNotStarted = errors.New("the agent has not started yet")

// Checks are the agent's readiness (B101): its socket up, its runtime answering. No leftover is
// held before W8f removes any.
func (h *Host) Checks() map[string]health.Check {
	return map[string]health.Check{
		"server": func(context.Context) error {
			connected := h.socket.Load()
			if connected == nil {
				return errNotStarted
			}
			if !connected.Connected() {
				return socket.ErrNotConnected
			}
			return nil
		},
		"runtime": func(ctx context.Context) error {
			runtime := h.engine.Load()
			if runtime == nil {
				return errNotStarted
			}
			return runtime.Ping(ctx)
		},
	}
}

// Start runs the socket and the runtime's event stream as identity until ctx ends. The socket
// starts first, and the event stream, whose hooks are where the agent follows and cleans up its
// containers (W8f), opens only once the first hello went out (socket.Greeted): the hello comes
// before any cleanup (B86's start order). W8f's cleanup at the start goes behind the same gate.
func (h *Host) Start(ctx context.Context, identity Identity) error {
	connection, err := socket.New(&socket.Options{
		ServerURL: h.options.ServerURL, Key: h.options.Key, Hello: h.hello(identity.Session),
		Welcomed: func(protocol.Welcome) {}, // the state machine (W8e) reads the assignments
		Fence:    h.fence, Emitter: h.options.Emitter, Registerer: h.options.Registerer, Namespace: h.options.Namespace,
		Rhythm: h.options.Rhythm,
	})
	if err != nil {
		return err
	}
	runtime, err := engine.New(&engine.Options{
		Socket: h.options.DockerSocket, Instance: identity.Instance.String(), Registerer: h.options.Registerer, Namespace: h.options.Namespace,
		ContainerEvent: func(events.Message) {}, // W8f follows its containers
		Opened:         func(bool) {},           // W8f lists its containers again at a reopening (B88)
	})
	if err != nil {
		return err
	}
	defer func() { _ = runtime.Close() }()
	h.socket.Store(connection)
	h.engine.Store(runtime)
	return runBoth(ctx, connection.Run, connection.Greeted(), runtime.Watch)
}

// hello is the hello of each connection (B82): the session, the version, the limits and the
// slots, none free, nothing occupied, held or abandoned before W8e's state machine.
func (h *Host) hello(session uuid.UUID) func() protocol.Hello {
	return func() protocol.Hello {
		return protocol.Hello{
			Type: protocol.TypeHello, Session: session, Version: h.options.Version, Limits: h.options.Limits,
			Capacity: protocol.Capacity{Runs: h.options.Runs}, Occupied: []uuid.UUID{}, Holding: []json.RawMessage{},
			Abandoned: []protocol.RunFence{},
		}
	}
}

// fence is the self-fence (B85): the agent stops every running sandbox and keeps those runs
// abandoned; it holds none before W8f, so it says so.
func (h *Host) fence() {
	we := wideevent.Begin(h.options.Emitter, "agent.fence")
	we.String("agent.fence", "no frame from a leader for the self-fence's bound; no running sandbox to stop").Success()
	we.Emit()
}

// runBoth runs first, and second once gate is closed, until ctx ends or either fails, which ends
// the other.
func runBoth(ctx context.Context, first func(ctx context.Context) error, gate <-chan struct{}, second func(ctx context.Context) error) error {
	running, cancel := context.WithCancel(ctx)
	defer cancel()
	ended := make(chan error, 2)
	var group sync.WaitGroup
	start := func(run func(ctx context.Context) error) {
		group.Go(func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					ended <- fmt.Errorf("panicked: %v", recovered)
				}
			}()
			ended <- run(running)
		})
	}
	start(first)
	var err error
	select {
	case <-gate:
		start(second)
		err = <-ended
	case err = <-ended:
	}
	cancel()
	group.Wait()
	close(ended)
	errs := []error{ignoreCanceled(err)}
	for other := range ended {
		errs = append(errs, ignoreCanceled(other))
	}
	return errors.Join(errs...)
}
