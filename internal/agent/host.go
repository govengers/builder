package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/moby/moby/api/types/events"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
)

// HostOptions are what the agent runs as who it is: its connection to the server and to the
// container runtime (B80, B82) and its assignments (B83 to B86); every field is required but
// Rhythm and RemoveLeftovers. ServerURL is BUILDER_URL, Key BUILDER_AGENT_KEY, DockerSocket
// DOCKER_SOCKET; Runs and Limits are what the hello offers (RUNS_AT_ONCE, SANDBOX_*). Executor
// executes the assignments and Store keeps their outcomes and releases (W8f's executor and
// files). RemoveLeftovers removes, after the first hello, what an earlier process of the agent
// left in the runtime (B86).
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
	Rhythm          socket.Rhythm
	Executor        runs.Executor
	Store           runs.Store
	RemoveLeftovers func(ctx context.Context) error
}

// Host is the agent's work as who it is: the socket to the leading server, the runtime's client
// with its event stream, and the state machine of its assignments.
type Host struct {
	options HostOptions
	socket  atomic.Pointer[socket.Socket]
	engine  atomic.Pointer[engine.Engine]
	machine atomic.Pointer[runs.Machine]
	// cleaned is the start's removal of what an earlier process left, done (B86).
	cleaned atomic.Bool
}

// NewHost checks the options.
func NewHost(options *HostOptions) (*Host, error) {
	if options == nil || options.ServerURL == "" || options.Key == "" || options.DockerSocket == "" || options.Runs < 0 ||
		options.Limits.CPUs <= 0 || options.Limits.Memory <= 0 || options.Limits.Processes <= 0 || options.Version == "" ||
		options.Emitter == nil || options.Registerer == nil || options.Executor == nil || options.Store == nil {
		return nil, errors.New("agent: the ServerURL, the Key, the DockerSocket, Runs, positive Limits, the Version, the Emitter, the Registerer, " +
			"the Executor and the Store are required")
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
		// B86, B101: no leftover held, neither of an earlier process nor of a run
		"leftovers": func(context.Context) error {
			machine := h.machine.Load()
			switch {
			case machine == nil:
				return errNotStarted
			case !h.cleaned.Load():
				return errors.New("what an earlier process of the agent left is not removed yet")
			case machine.Leftovers() > 0:
				return fmt.Errorf("%d sandboxes are left; their removal is tried again", machine.Leftovers())
			}
			return nil
		},
	}
}

// Start runs the agent as identity until ctx ends. Its kept outcomes and releases come back first,
// then the socket starts: the hello goes out before anything is touched (B86's start order). The
// removal of what an earlier process left and the runtime's event stream, whose hooks are where the
// agent follows and cleans up its containers (W8f), begin only behind socket.Greeted. At ctx's end
// the agent stops as B86 says while its socket still delivers: no free slot, its runs finished
// errored "the agent stopped", their sandboxes removed and released; then the socket closes.
func (h *Host) Start(ctx context.Context, identity Identity) error {
	var connection *socket.Socket
	machine, err := runs.New(runs.Options{
		Runs: h.options.Runs, Executor: h.options.Executor, Store: h.options.Store, Emitter: h.options.Emitter, Cleaning: true,
		Send: func(generation int64, frame any) error { return connection.Send(generation, frame) },
	})
	if err != nil {
		return err
	}
	if err := machine.Restore(); err != nil {
		return err
	}
	connection, err = socket.New(&socket.Options{
		ServerURL: h.options.ServerURL, Key: h.options.Key,
		Hello:    func() protocol.Hello { return machine.Hello(identity.Session, h.options.Version, h.options.Limits) },
		Welcomed: machine.Welcomed, Frame: machine.Frame, Delivering: machine.Deliver, Holding: machine.Holding,
		Fence: func() { h.fence(); machine.Fence() }, Emitter: h.options.Emitter, Registerer: h.options.Registerer,
		Namespace: h.options.Namespace, Rhythm: h.options.Rhythm,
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
	h.machine.Store(machine)
	h.socket.Store(connection)
	h.engine.Store(runtime)
	// The socket outlives ctx by the stop: the stop's frames go out on it.
	delivering, closeSocket := context.WithCancel(context.WithoutCancel(ctx))
	defer closeSocket()
	stopping := context.AfterFunc(ctx, func() {
		bounded, cancel := context.WithTimeout(context.Background(), stopBound)
		defer cancel()
		machine.Stop(bounded)
		machine.Close()
		closeSocket()
	})
	defer stopping()
	return runBoth(delivering, connection.Run, connection.Greeted(), func(running context.Context) error {
		go h.removeLeftovers(running, machine)
		return runtime.Watch(running)
	})
}

// stopBound bounds the agent's stop (B86): its runs' verdicts and removals within a container's
// usual termination grace.
const stopBound = 25 * time.Second

// removeLeftovers removes what an earlier process of the agent left in the runtime (B86), again
// with backoff while something is left; until it is done the agent is not ready and reports no
// free slot, so no assignment prepares beside the removal.
func (h *Host) removeLeftovers(ctx context.Context, machine *runs.Machine) {
	cleaned := func() {
		h.cleaned.Store(true)
		machine.Cleaned()
	}
	if h.options.RemoveLeftovers == nil {
		cleaned()
		return
	}
	wait := 500 * time.Millisecond
	for {
		err := h.options.RemoveLeftovers(ctx)
		if err == nil {
			cleaned()
			return
		}
		we := wideevent.Begin(h.options.Emitter, "agent.leftovers")
		we.Bool("degraded", true).Failure(err)
		we.Emit()
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
		wait = min(2*wait, 30*time.Second)
	}
}

// fence says that the self-fence stops the running sandboxes and keeps those runs abandoned (B85).
func (h *Host) fence() {
	we := wideevent.Begin(h.options.Emitter, "agent.fence")
	we.String("agent.fence", "no frame from a leader for the self-fence's bound: the running sandboxes stop").Success()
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
