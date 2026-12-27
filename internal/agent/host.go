package agent

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
)

// HostOptions are what the agent runs as who it is: its connection to the server and to the
// container runtime (B80, B82) and its assignments (B83 to B86); every field is required but
// Rhythm, StopBound, Relay, AgentDirectory and DockerVolumeDirectory. ServerURL is BUILDER_URL, Key BUILDER_AGENT_KEY, Runtime makes
// the client of the sandboxes' runtime (B149) for the instance's sandboxes; Runs and Limits are what the hello offers (RUNS_AT_ONCE, SANDBOX_*), Architecture
// what it names (HostArchitecture, B130). Executions
// builds what executes the assignments once the agent knows who it is and has its runtime's
// client (W8f's executor, ExecutionsOf), with the agent's shutdown context, which ends once its
// stop is done (B86): the bound of every sandbox's removal. Store keeps their outcomes and
// releases (FileStore). Relay, nil until W8f-2b, builds the log relay (B89) once the agent's
// socket exists, the one it sends through.
type HostOptions struct {
	ServerURL string
	Key       string
	Runtime   func(instance string) (containers.Runtime, error)
	// RuntimeName is the one the hello names (B150), model.RuntimeDocker or "" for Docker: the
	// policy of the agent's runs tells its greens from the other runtime's by it.
	RuntimeName  string
	Runs         int
	Limits       protocol.Limits
	Architecture protocol.Architecture
	Version      string
	// Projects are the only projects the agent takes work of (PROJECTS, B158), none for every one.
	Projects   model.AgentProjects
	Emitter    wideevent.Emitter
	Registerer prometheus.Registerer
	Namespace  string
	// Rhythm is the socket's timing, zero for B82's and B85's.
	Rhythm socket.Rhythm
	// StopBound bounds the agent's stop, zero for B86's 25 s; PoolRhythm how often the pool reads
	// its targets' digests again, zero for PoolRhythm (B83).
	StopBound time.Duration
	// SaveBound bounds what follows it, the save of the caches (B177), zero for 60 s.
	SaveBound  time.Duration
	PoolRhythm time.Duration
	// Drain, nil for an agent that is never drained, takes the agent out of service once it is
	// closed: no new run, what it holds finished, then its stop (under a drainSayer it stays
	// instead, until its stop).
	Drain      <-chan struct{}
	Executions func(shutdown context.Context, identity Identity, sandboxes containers.Runtime) (Executions, error)
	Store      runs.Store
	Relay      func(sender *socket.Socket) Relay
	// WorkspaceBounds takes the bounds of a workspace each welcome names (B82), the checkout's.
	WorkspaceBounds *checkout.Bounds
	// AgentDirectory is the agent's directory, on the data directory's volume, whose free space
	// bounds the pulls (B145); empty, or with a runtime that pulls nothing for the agent, it pulls
	// nothing.
	AgentDirectory string
	// DockerVolumeDirectory is a directory on the volume of Docker's images, whose free space
	// bounds the pulls beside the data directory's; empty, that volume is not watched.
	DockerVolumeDirectory string
	// DiskLowBytes is the free space under which the agent gives way (DISK_LOW_GIBIBYTES), 0 for
	// never; it needs an AgentDirectory.
	DiskLowBytes int64
	// DiskFloorBytes is the free space under which it drops all it can do without
	// (DISK_FLOOR_GIBIBYTES), 0 for no such step; under DiskLowBytes.
	DiskFloorBytes int64
	// CacheMaximumBytes bounds the caches of all projects together (CACHE_TOTAL_MAXIMUM_GIBIBYTES), 0 for
	// no such bound.
	CacheMaximumBytes int64
}

// Relay copies the runs' logs to the leader (B89, W8f-2b). It is safe for concurrent use: its
// methods are called from the socket's reader, the state machine's hooks, the stop's task and
// Start's return at once.
//
// Resend answers the leader's `resend`. Welcomed reads the log lengths a welcome names and sends
// nothing: the connection does not deliver yet. Deliver starts the sends once a connection
// delivers. Nothing is sent while the agent is fenced: no connection delivers then.
//
// Follow and Settled come from the state machine (runs.Options): Follow names a pair whose log the
// relay copies (restored: the log is final on disk, the relay ends it itself); Settled says the
// leader wants no more of a pair's log, and why. Settled must stay short, stop the pair's copy and
// remove what the reason allows at once: the run's next pair starts only once it returned, and its
// log has the same path.
//
// Flush, at the agent's stop, waits until the copies sent what their logs hold, and logEnd where a
// log is complete, on the delivering connection, or until ctx ends: nil at once without one; what
// it could not send the next start sends (B86, B89). Close ends its copies; the Host calls it
// last, once the state machine ended: no method is called after it.
type Relay interface {
	Resend(data []byte) error
	Welcomed(welcome protocol.Welcome)
	Deliver()
	Follow(pair runs.Pair, restored bool)
	Settled(pair runs.Pair, why runs.Ending)
	Flush(ctx context.Context) error
	Close()
}

// Host is the agent's work as who it is: the socket to the leading server, the runtime's client
// with its event stream, and the state machine of its assignments.
type Host struct {
	options HostOptions
	socket  atomic.Pointer[socket.Socket]
	runtime atomic.Pointer[runtimeSide]
	machine atomic.Pointer[runs.Machine]
	// drained is a drain that reached its end (B153).
	drained atomic.Bool
	// cleaned is the start's removal of what an earlier process left, done (B86).
	cleaned atomic.Bool
	// cachesMarked is set once the start marked the caches in use (B177): from then on a stop
	// saves them.
	cachesMarked atomic.Bool
	// cleanedSignal is closed once cleaned is set.
	cleanedSignal chan struct{}
	// sending, nil but in tests, is called before each frame is written: a slow sender.
	sending func()
	// freeBytes reads a volume's free space before a pull; datadir.FreeBytes but in tests.
	freeBytes func(directory string) (int64, error)
}

// NewHost checks the options.
func NewHost(options *HostOptions) (*Host, error) {
	if options == nil || options.ServerURL == "" || options.Key == "" || options.Runtime == nil || options.Runs < 0 ||
		options.Limits.CPUs <= 0 || options.Limits.Memory <= 0 || options.Limits.Processes <= 0 || options.Version == "" ||
		options.Emitter == nil || options.Registerer == nil || options.Executions == nil || options.Store == nil || options.WorkspaceBounds == nil {
		return nil, errors.New("agent: the ServerURL, the Key, the Runtime, Runs, positive Limits, the Version, the Emitter, the Registerer, " +
			"Executions, the Store and the WorkspaceBounds are required")
	}
	if err := protocol.CheckArchitecture(options.Architecture); err != nil {
		return nil, fmt.Errorf("agent: the Architecture: %w", err)
	}
	if _, err := socket.URL(options.ServerURL); err != nil {
		return nil, fmt.Errorf("agent: %w", err) // before the lock: a typo takes no directory
	}
	return &Host{options: *options, freeBytes: datadir.FreeBytes, cleanedSignal: make(chan struct{})}, nil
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
			started := h.runtime.Load()
			if started == nil {
				return errNotStarted
			}
			return started.runtime.Ping(ctx)
		},
		// B86, B101: no leftover held, neither of an earlier process nor of a run. A directory that cannot
		// be removed is none: it holds no slot, and a readiness that fails for good would stop a rollout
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
// errored "the agent stopped", their sandboxes removed and released, and those frames written;
// then the socket closes. A closed Drain ends it too, ending no run (under a drainSayer only at
// ctx's end after it): Start then answers errDrained. Start returns once every task it started ended.
func (h *Host) Start(ctx context.Context, identity Identity) error {
	shutdown, shut := context.WithCancel(context.Background()) // ends once the stop is done, or at any failed start
	defer shut()
	side, err := h.executions(shutdown, identity)
	if err != nil {
		return err
	}
	executions := side.executions
	defer func() { _ = side.runtime.Close() }()
	var connection *socket.Socket
	relay := &relayed{} // its relay is built once the socket exists, before anything calls it
	pool := newPool(side.runtime.Digest, h.options.Emitter, cmp.Or(h.options.PoolRhythm, PoolRhythm))
	pool.projects = h.options.Projects
	machine, err := runs.New(runs.Options{
		Runs: h.options.Runs, Executor: observing{Executor: restricted{Executor: executions, projects: h.options.Projects}, pool: pool}, Store: h.options.Store, Emitter: h.options.Emitter, Cleaning: true,
		LogBytes: executions.LogBytes, Follow: relay.follow,
		Settled: func(pair runs.Pair, why runs.Ending) { relay.settled(pair, why); executions.Settled(pair) },
		Send: func(generation int64, frame any) error {
			if h.sending != nil {
				h.sending()
			}
			return connection.Send(generation, frame)
		},
	})
	if err != nil {
		return err
	}
	defer func() { // whatever ended the agent: nothing executes on and no worker of the machine outlives Start
		machine.Fence()
		shut() // the removals still running end; what they left is the next start's leftover (B86)
		machine.Close()
		machine.Wait()
		relay.close() // last: no hook of the machine runs after its end
	}()
	connection, err = socket.New(&socket.Options{
		ServerURL: h.options.ServerURL, Key: h.options.Key,
		Hello: func() protocol.Hello {
			hello := machine.Hello(identity.Session, h.options.Version, h.options.Limits)
			hello.Architecture, hello.Projects = h.options.Architecture, h.options.Projects
			if model.AgentRuntime(h.options.RuntimeName) != model.RuntimeDocker { // absent for Docker (B150)
				hello.Runtime = protocol.RuntimeName(h.options.RuntimeName)
			}
			return hello
		},
		Welcomed: relay.welcomedOf(machine, pool, h.options.WorkspaceBounds), Frame: relay.frameOf(machine, pool),
		Delivering: relay.deliveringOf(machine, pool),
		Holding:    machine.Holding, Fence: func() { h.fence(); machine.Fence() }, Emitter: h.options.Emitter,
		Registerer: h.options.Registerer, Namespace: h.options.Namespace, Rhythm: h.options.Rhythm,
	})
	if err != nil {
		return err
	}
	if h.options.Relay != nil {
		relay.relay = h.options.Relay(connection) // a factory that answers nil leaves the agent without one
	}
	pool.send = connection.Send
	drain, err := h.restore(ctx, side.sayer, machine) // the socket starts only below: before the hello
	if err != nil {
		return err
	}
	h.machine.Store(machine)
	h.socket.Store(connection)
	h.runtime.Store(&side)
	// The tasks run on a context detached from ctx: the socket outlives ctx by the stop, whose frames
	// go out on it; the stop's task ends them all once it is done.
	// The group's end, the stop done or a task failed, ends the shutdown context at once: removals
	// still waiting on it (the start check's probe, a release) end before the tasks are joined (B86).
	err = runTasks(context.WithoutCancel(ctx), shut, connection.Greeted(), []task{connection.Run, h.stop(ctx, drain, machine, relay)}, h.greeted(side, machine, pool))
	if err == nil && h.Drained() {
		return errDrained
	}
	return err
}

// greeted are the tasks that begin once the hello went out; with an AgentDirectory, one of them
// pulls what the pool finds lacking (B145).
func (h *Host) greeted(side runtimeSide, machine *runs.Machine, pool *pool) []task {
	tasks := []task{
		func(running context.Context) error { return h.prepare(running, side, machine) },
		side.executions.Background,
		h.removeSetAside(side.executions),
		side.watch,
		pool.run,
	}
	keeper := h.roomKeeper(side, machine)
	if keeper != nil {
		keeper.look() // before the socket starts: the first capacity report knows a full disk
		tasks = append(tasks, keeper.watch, keeper.clean)
	}
	if directory := h.options.AgentDirectory; directory != "" && side.images != nil {
		pulling := newImages(side.images, h.freeForImages, h.options.Emitter, pool.signal)
		if keeper != nil {
			pulling.full, keeper.back = keeper.full, pulling.signal // a full disk takes no new image either
		}
		pool.looked, pool.pulls = pulling.look, pulling.states
		tasks = append(tasks, func(running context.Context) error {
			if h.options.DockerVolumeDirectory == "" {
				sayUnwatched(running, side.images, filepath.Dir(directory), h.options.Emitter) // <data>/agent
			}
			return pulling.run(running)
		})
	}
	return tasks
}

// roomKeeper is the keeper of the agent's disk, nil where neither a mark nor a bound is set.
func (h *Host) roomKeeper(side runtimeSide, machine *runs.Machine) *roomKeeper {
	low := h.options.DiskLowBytes
	if h.options.AgentDirectory == "" {
		low = 0 // no directory whose volume to watch
	}
	if low == 0 && h.options.CacheMaximumBytes == 0 {
		return nil
	}
	// the agent's own volume alone: its removals free nothing on another the runtime has
	free := func() (int64, error) { return h.freeBytes(h.options.AgentDirectory) }
	return &roomKeeper{
		low: low, floor: h.options.DiskFloorBytes, maximum: h.options.CacheMaximumBytes, free: free, space: side.executions,
		say: machine.SetNoRoom, emitter: h.options.Emitter, cleaned: h.cleanedSignal, wake: make(chan struct{}, 1),
	}
}

// freeForImages is the least free space of the volumes a pull may fill.
func (h *Host) freeForImages() (int64, error) {
	free, err := h.freeBytes(h.options.AgentDirectory)
	if err != nil || h.options.DockerVolumeDirectory == "" {
		return free, err
	}
	docker, err := h.freeBytes(h.options.DockerVolumeDirectory)
	return min(free, docker), err
}

// runtimeSide is the agent's runtime, the executions on it, and the first opening of its watch.
type runtimeSide struct {
	runtime    containers.Runtime
	images     imageRuntime
	sayer      drainSayer
	executions Executions
	opened     chan struct{}
}

// executions builds the runtime's client and the executions on it.
func (h *Host) executions(shutdown context.Context, identity Identity) (runtimeSide, error) {
	client, err := h.options.Runtime(identity.Instance.String())
	if err != nil {
		return runtimeSide{}, err
	}
	executions, err := h.options.Executions(shutdown, identity, client)
	if err != nil {
		_ = client.Close()
		return runtimeSide{}, err
	}
	images, _ := client.(imageRuntime) // Docker's client alone: a cluster's kubelet pulls (B145)
	sayer, _ := client.(drainSayer)
	return runtimeSide{runtime: client, images: images, sayer: sayer, executions: executions, opened: make(chan struct{})}, nil
}

// watch is the task of the runtime's events: those of the agent's containers go to the
// executions. It begins behind socket.Greeted.
func (s runtimeSide) watch(ctx context.Context) error {
	var once sync.Once
	return s.runtime.Watch(ctx, func(event containers.Event) { s.route(&once, event) })
}

// route hands one event to the executions (B88). The first ActivityMissed says that the watch
// listens; at every later one reports may be lost, and the runtime is asked again.
func (s runtimeSide) route(once *sync.Once, event containers.Event) {
	switch event.Kind {
	case containers.ContainerExited:
		s.executions.ContainerDied(event.Container)
	case containers.MemoryKill:
		s.executions.ContainerOOM(event.Container)
	case containers.ActivityMissed:
		first := false
		once.Do(func() { first = true; close(s.opened) })
		if !first {
			resyncing, cancel := context.WithTimeout(context.Background(), resyncBound)
			defer cancel()
			s.executions.Resync(resyncing)
		}
	}
}

// Drained says whether the agent ended its work by a drain that was completed, not cut short.
func (h *Host) Drained() bool { return h.drained.Load() }

// stop is the task of the agent's stop at ctx's end (B86), or once a drained agent holds nothing;
// it ends the other tasks once done. A closed drain drains it. Under a runtime that would start it
// again (drainSayer) the agent says that it drains and then that it is drained, and stays until
// ctx ends.
func (h *Host) stop(ctx context.Context, drain <-chan struct{}, machine *runs.Machine, relay *relayed) task {
	return func(running context.Context) error {
		sayer := h.runtime.Load().sayer // stored before the tasks start
		select {
		case <-ctx.Done():
		case <-running.Done():
			return nil // another task ended the agent
		case <-drain:
			if h.drainAndStay(ctx, running, sayer, machine); running.Err() != nil {
				return nil
			}
		}
		// One deadline for both, and Flush is best effort: the sender writes the stop's frames while
		// Stop waits, and whatever is not written by the deadline (a late removal's released, a
		// verdict queued again) is held durably, an outcome or a release in the store, and sent by
		// the next start's hello, with its capacity counted anew (B86).
		bounded, cancel := context.WithTimeout(context.Background(), cmp.Or(h.options.StopBound, stopBound))
		defer cancel()
		we := wideevent.Begin(h.options.Emitter, "agent.stop")
		defer we.Emit()
		machine.Stop(bounded)
		machine.Flush(bounded)
		relay.flush(bounded) // the runs' last output and logEnd, after their final frames
		// The close handshake, within the same bound: the leader answers only once it read every
		// frame before the close, the relay's last log bytes among them (B86, B89).
		closed := socket.StopNoConnection
		if connection := h.socket.Load(); connection != nil {
			closed = connection.Stop(bounded)
		}
		we.String("agent.close", closed)
		if closed == socket.StopTimedOut || closed == socket.StopEnded {
			we.Bool("degraded", true) // the leader may lack what it had not read: the next start sends a kept outcome's log again
		}
		h.saveCaches(machine, we)
		we.Success()
		return errStopDone
	}
}

// resyncBound bounds the runtime's questions after its event stream opened again (B88).
const resyncBound = 30 * time.Second

// relayed hands the log relay what is its own, nothing while there is none (W8f-2b).
type relayed struct{ relay Relay }

// frameOf hands the leader's `resend` to the relay, its `poolTargets` to the pool and every
// other frame to the machine.
func (r *relayed) frameOf(machine *runs.Machine, pool *pool) func(frameType string, data []byte) error {
	return func(frameType string, data []byte) error {
		switch {
		case frameType == protocol.TypeResend && r.relay != nil:
			return r.relay.Resend(data)
		case frameType == protocol.TypePoolTargets:
			return pool.retarget(data)
		}
		return machine.Frame(frameType, data)
	}
}

// welcomedOf keeps a welcome's bounds of a workspace for the checkout, then tells the machine of
// the welcome, the pool and the relay, which only read it: the connection delivers nothing yet. The bounds
// come first, so no assignment of the welcome runs a checkout before them. A welcome that names
// none (an older leader) clears earlier ones: its runs are refused at their checkout (B82).
func (r *relayed) welcomedOf(machine *runs.Machine, pool *pool, bounds *checkout.Bounds) func(welcome protocol.Welcome) {
	return func(welcome protocol.Welcome) {
		if named := welcome.WorkspaceBounds; named != nil {
			bounds.Set(model.TreeBounds{MaximumFiles: named.MaximumFiles, MaximumBytes: named.MaximumBytes})
		} else {
			bounds.Clear()
		}
		machine.Welcomed(welcome)
		pool.welcomed(welcome)
		if r.relay != nil {
			r.relay.Welcomed(welcome)
		}
	}
}

// deliveringOf tells the machine that a connection delivers, then the pool and the relay.
func (r *relayed) deliveringOf(machine *runs.Machine, pool *pool) func() {
	return func() {
		machine.Deliver()
		pool.deliver()
		if r.relay != nil {
			r.relay.Deliver()
		}
	}
}

// follow is the machine's Follow for the relay.
func (r *relayed) follow(pair runs.Pair, restored bool) {
	if r.relay != nil {
		r.relay.Follow(pair, restored)
	}
}

// flush flushes the relay at the agent's stop, nothing without one; what it could not send the
// next start sends.
func (r *relayed) flush(ctx context.Context) {
	if r.relay != nil {
		_ = r.relay.Flush(ctx) // best effort within the stop's bound (B86)
	}
}

// close closes the relay, nothing without one.
func (r *relayed) close() {
	if r.relay != nil {
		r.relay.Close()
	}
}

// settled is the machine's Settled for the relay.
func (r *relayed) settled(pair runs.Pair, why runs.Ending) {
	if r.relay != nil {
		r.relay.Settled(pair, why)
	}
}

// stopBound bounds the agent's stop (B86): its runs' verdicts, removals and last frames within a
// container's usual termination grace.
const stopBound = 25 * time.Second

// savingBound bounds the write of the caches to the drive that follows the stop (B177).
const savingBound = 60 * time.Second

// errStopDone ends the agent's tasks once its stop is done.
var errStopDone = errors.New("the agent stopped")

// accessChecked is a runtime that can say before its first use whether the agent may use it, as
// pods can: without the right to them, the removal of the leftovers would only retry for ever.
type accessChecked interface {
	CheckAccess(ctx context.Context) error
}

// errDrained is Start's end after a drain: the one end of its work that no stop asked for.
var errDrained = errors.New("agent: drained")

// prepare readies the agent for its first assignment once its hello went out, while it reports no
// free slot and is not ready: the runtime's rights checked where it can say, what an earlier
// process left removed (B86), a sandbox of it proven (B88, B156: a failure of either check refuses
// the agent's start), and its event stream open, so no sandbox is
// created before the stream that tells its end (B91). Then its slots count. It ends with ctx.
func (h *Host) prepare(ctx context.Context, side runtimeSide, machine *runs.Machine) error {
	executions := side.executions
	if checked, ok := side.runtime.(accessChecked); ok {
		if err := checked.CheckAccess(ctx); err != nil {
			return fmt.Errorf("agent: the start check of the runtime's access: %w", err)
		}
	}
	if err := h.removeLeftovers(ctx, executions, machine); err != nil {
		return err
	}
	if err := h.useCaches(ctx, executions); err != nil {
		return err
	}
	if err := executions.Prove(ctx); err != nil {
		return fmt.Errorf("agent: the start check of the runtime's sandbox: %w", err)
	}
	select {
	case <-side.opened:
	case <-ctx.Done():
		return ctx.Err()
	}
	h.cleaned.Store(true)
	machine.Cleaned()
	close(h.cleanedSignal) // behind the report: the removals begin
	return nil
}

// useCaches keeps or drops what an earlier process left in the caches and marks them in use
// (B177), before the first sandbox; an error refuses the agent's start.
func (h *Host) useCaches(ctx context.Context, executions Executions) error {
	we := wideevent.Begin(h.options.Emitter, "agent.caches")
	defer we.Emit()
	start, err := executions.UseCaches(ctx)
	we.Bool("agent.caches.kept", start.Kept).String("agent.caches.reason", start.Reason).Int("agent.caches.removed", start.Removed)
	if err != nil {
		we.Failure(err)
		return fmt.Errorf("agent: the caches: %w", err)
	}
	h.cachesMarked.Store(true)
	if start.Unwritten != nil {
		we.Bool("degraded", true).String("agent.caches.unwritten", start.Unwritten.Error())
	}
	we.Success()
	return nil
}

// removeSetAside is the task that removes what useCaches moved aside, once the start is done.
func (h *Host) removeSetAside(executions Executions) task {
	return func(ctx context.Context) error {
		select {
		case <-h.cleanedSignal:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := executions.RemoveSetAsideCaches(ctx); err != nil && ctx.Err() == nil {
			h.failing("agent.caches_removal_failed")(err) // the hourly sweep of the caches tries again
		}
		return nil
	}
}

// saveCaches marks the caches saved at the agent's stop (B177): within its bound it waits until no
// run executes any more, the removal of a sandbox may outlast the stop's, and writes them to the
// drive. What it cannot save the next start after a restart of the host removes: so a stop while
// the start's proof still holds its sandbox saves nothing.
func (h *Host) saveCaches(machine *runs.Machine, we *wideevent.Event) {
	if !h.cachesMarked.Load() {
		return
	}
	saving, cancel := context.WithTimeout(context.Background(), cmp.Or(h.options.SaveBound, savingBound))
	defer cancel()
	err := machine.AwaitExecutions(saving)
	if err != nil {
		err = fmt.Errorf("a run still executes: %w", err)
	} else {
		err = h.runtime.Load().executions.SaveCaches(saving)
	}
	we.Bool("agent.caches.saved", err == nil)
	if err != nil {
		we.Bool("degraded", true).String("agent.caches.unsaved", err.Error())
	}
}

// removeLeftovers removes what an earlier process of the agent left in the runtime (B86) and the
// logs no kept outcome names of runs the machine does not hold (B89), again with backoff while
// something is left. It ends with ctx.
func (h *Host) removeLeftovers(ctx context.Context, executions Executions, machine *runs.Machine) error {
	began := time.Now()
	attempts := 0
	wait := 500 * time.Millisecond
	for {
		attempts++
		err := executions.RemoveLeftovers(ctx)
		if err == nil { // and the logs no kept outcome names, but never one of a run the machine holds (B89)
			err = executions.RemoveOrphanLogs(machine.Holds)
		}

		we := wideevent.Begin(h.options.Emitter, "agent.leftovers")
		we.Int("agent.leftovers.attempts", attempts).Duration("duration", time.Since(began))
		if err == nil {
			we.Success()
			we.Emit()
			h.unpinStale(ctx, executions, machine)
			return nil
		}
		we.Bool("degraded", true).Failure(err)
		we.Emit()
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
		wait = min(2*wait, 30*time.Second)
	}
}

// unpinStale removes the pins of pairs the machine does not hold (B92); a failure costs only space,
// is said on a wide event and stops nothing: the next start tries again. A pin whose fence cannot
// be read stays and is named on the same event.
func (h *Host) unpinStale(ctx context.Context, executions Executions, machine *runs.Machine) {
	malformed, err := executions.UnpinStale(ctx, machine.HoldsPair)
	if err == nil && len(malformed) == 0 {
		return
	}
	we := wideevent.Begin(h.options.Emitter, "agent.unpin_stale")
	defer we.Emit()
	if len(malformed) > 0 { // kept: a pin whose fence cannot be read is no pair's to take
		we.Int("agent.pins_malformed", len(malformed)).String("agent.pins_malformed_names", strings.Join(malformed, ","))
	}
	if err != nil {
		we.Bool("degraded", true).Failure(err)
		return
	}
	we.Success()
}

// fence says that the self-fence stops the running sandboxes and keeps those runs abandoned (B85).
func (h *Host) fence() {
	we := wideevent.Begin(h.options.Emitter, "agent.fence")
	we.String("agent.fence", "no frame from a leader for the self-fence's bound: the running sandboxes stop").Success()
	we.Emit()
}

// task is one of the agent's concurrent works; it ends with its context.
type task func(ctx context.Context) error

// runTasks runs first, and behind once gate is closed, until one of them fails or panics, which
// ends the others and calls ended at once, before they are joined; it returns once every one
// ended, with their errors (a cancellation and the stop's end are none).
func runTasks(ctx context.Context, ended func(), gate <-chan struct{}, first, behind []task) error {
	running, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(running, ended)() // a bare cancel: it cannot fail
	var (
		group sync.WaitGroup
		mutex sync.Mutex
		errs  []error
	)
	start := func(run task) {
		group.Go(func() {
			err := protected(running, run)
			if err == nil {
				return
			}
			mutex.Lock()
			errs = append(errs, ignoreEnded(err))
			mutex.Unlock()
			cancel()
		})
	}
	for _, run := range first {
		start(run)
	}
	select {
	case <-gate:
		for _, run := range behind {
			start(run)
		}
	case <-running.Done():
	}
	group.Wait()
	return errors.Join(errs...)
}

// protected runs run, its panic an error.
func protected(ctx context.Context, run task) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("panicked: %v", recovered)
		}
	}()
	return run(ctx)
}

// ignoreEnded drops the ends that are no failure: a cancellation and the stop's end.
func ignoreEnded(err error) error {
	if errors.Is(err, errStopDone) {
		return nil
	}
	return ignoreCanceled(err)
}
