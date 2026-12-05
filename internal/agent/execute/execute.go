package execute

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runner/protocol"
)

// The bounds of an execution (B87, B88).
const (
	// connectTimeout bounds the runner's connection after its container started.
	connectTimeout = 30 * time.Second
	// stopGrace is the command's grace after the timeout's stop; drainBound the runner's drain,
	// reportAfter what the agent waits for `exited` beyond both (B88).
	stopGrace   = 10 * time.Second
	drainBound  = 5 * time.Second
	reportAfter = 10 * time.Second
	// echoTimeout bounds the runner's echo of the probe after the reads (B88).
	echoTimeout = time.Second
	// endTimeout bounds the slow path's wait for a killed container's die event; the runtime's
	// worst measured lag is 21 s (B85), beyond it the container's state decides.
	endTimeout = 30 * time.Second
)

// Assignment is a run as the agent executes it: its fence, a sandbox id of its own (never reused,
// B90), the image's id the runtime answered (never its reference, B74, B91), the command, its
// timeout and the job's environment (B87).
type Assignment struct {
	Run         uuid.UUID
	Fence       int64
	Project     uuid.UUID
	Sandbox     uuid.UUID
	Image       string
	Command     []string
	Timeout     time.Duration
	Environment []string
	Limits      Limits
}

// Limits are a sandbox's limits (B90).
type Limits struct {
	CPUs      float64
	Memory    int64
	Processes int64
}

// Options are an Executor's dependencies; every field but Output is required. DataDirectory is
// the shared root of B80, Instance the agent's (the label of its containers, B90), RunnerBinary the
// agent's binary under the data directory, mounted read-only as the runner (B87). Checkout writes
// the run's workspace into a directory (B69). Output takes the command's output in order (B89).
type Options struct {
	DataDirectory string
	Instance      string
	RunnerBinary  string
	Runtime       Runtime
	Cgroups       Cgroups
	Checkout      func(ctx context.Context, assignment Assignment, workspace string) error
	Caches        []string
	Output        func(run uuid.UUID, data []byte)
}

// Executor executes assignments in cold sandboxes (B86 to B90).
type Executor struct {
	options Options

	mutex sync.Mutex
	died  map[string]chan Died // by container id: the die events the agent's one stream routes
}

// Died is a container's end as the runtime's event stream told it.
type Died struct {
	OOM bool
}

// New checks the options.
func New(options Options) (*Executor, error) {
	if options.DataDirectory == "" || options.Instance == "" || options.RunnerBinary == "" || options.Runtime == nil ||
		options.Cgroups.Root == "" || options.Checkout == nil {
		return nil, errors.New("execute: DataDirectory, Instance, RunnerBinary, Runtime, Cgroups and Checkout are required")
	}
	if options.Output == nil {
		options.Output = func(uuid.UUID, []byte) {}
	}
	return &Executor{options: options, died: map[string]chan Died{}}, nil
}

// ContainerDied hands a die (or oom) event of a container the agent watches to its execution; the
// agent's event stream calls it and it returns at once.
func (e *Executor) ContainerDied(containerID string, died Died) {
	e.mutex.Lock()
	channel := e.died[containerID]
	e.mutex.Unlock()
	if channel != nil {
		select {
		case channel <- died:
		default: // one end is enough
		}
	}
}

// Result is an execution's end: its outcome by B88, and when the runner acknowledged the
// command's start, if it did.
type Result struct {
	Outcome model.Outcome
	Stages  Stages
	release func(ctx context.Context)
}

// Stages are the boundaries of an execution the agent saw (B99): its container started (claim,
// cold), the runner's acknowledgement of exec (handoff), the command's end as the runner reaped it
// (command) and the verdict decided (collect). A zero time is a boundary not reached.
type Stages struct {
	Claimed   time.Time
	Started   time.Time
	Exited    time.Time
	Collected time.Time
}

// Release lets the runner go and removes the sandbox at once (B88): after the verdict was saved
// and `finished` sent, never before; the verdict does not wait for the removal.
func (r Result) Release(ctx context.Context) {
	if r.release != nil {
		r.release(ctx)
	}
}

// Execute runs the assignment in a cold sandbox and decides its outcome (B88): prepared, the job
// sent, the evidence of its end read. A sandbox that could not be prepared is `errored`. The
// caller saves the outcome, sends `finished`, then calls Result.Release.
func (e *Executor) Execute(ctx context.Context, assignment Assignment) Result {
	box, err := e.prepare(ctx, assignment)
	result := Result{}
	if box != nil {
		result.release = func(ctx context.Context) {
			if box.session != nil {
				_ = box.session.Send(protocol.Release{}) // the runner may be gone already
			}
			e.remove(ctx, box)
		}
	}
	if err != nil {
		result.Outcome = errored("the sandbox could not be prepared: " + model.SummaryLine(err.Error()))
		return result
	}
	result.Stages.Claimed = box.claimed
	evidence, follow := e.supervise(ctx, box, assignment)
	result.Outcome, result.Stages.Collected = Verdict(evidence), time.Now()
	if follow != nil {
		result.Stages.Started, result.Stages.Exited = follow.startedAt, follow.exitedAt
	}
	return result
}

// sandbox is one prepared sandbox.
type sandbox struct {
	directory string
	network   string
	container string
	session   *Session
	died      chan Died
	claimed   time.Time
}

// Names of a sandbox's resources carry its id, never reused (B90).
func sandboxName(id uuid.UUID) string { return "builder-sandbox-" + id.String() }

// prepare lays out the sandbox's directory, listens for its runner, checks out its workspace and
// creates and starts its network and container.
func (e *Executor) prepare(ctx context.Context, assignment Assignment) (*sandbox, error) {
	box := &sandbox{directory: filepath.Join(e.options.DataDirectory, "agent", "sandboxes", assignment.Sandbox.String()), died: make(chan Died, 1)}
	for _, directory := range []string{"socket", "workspace"} {
		if err := os.MkdirAll(filepath.Join(box.directory, directory), 0o755); err != nil { //nolint:gosec // G301: the sandbox's user reads them
			return nil, err
		}
	}
	session, err := Listen(filepath.Join(box.directory, "socket", "agent.sock"))
	if err != nil {
		return nil, err
	}
	box.session = session
	if err := e.options.Checkout(ctx, assignment, filepath.Join(box.directory, "workspace")); err != nil {
		return box, fmt.Errorf("check out the workspace: %w", err)
	}
	labels := e.labels(assignment)
	if err := e.options.Runtime.CreateNetwork(ctx, sandboxName(assignment.Sandbox), labels); err != nil {
		return box, err
	}
	box.network = sandboxName(assignment.Sandbox)
	id, err := e.options.Runtime.CreateContainer(ctx, e.spec(assignment, box, labels))
	if err != nil {
		return box, err
	}
	box.container = id
	e.mutex.Lock()
	e.died[id] = box.died
	e.mutex.Unlock()
	if err := e.options.Runtime.StartContainer(ctx, id); err != nil {
		return box, err
	}
	box.claimed = time.Now()
	return box, nil
}

func (e *Executor) labels(assignment Assignment) map[string]string {
	return map[string]string{
		"builder.sandbox": assignment.Sandbox.String(), "builder.agent": e.options.Instance, "builder.project": assignment.Project.String(),
	}
}

// spec is the sandbox's container (B90): the runner as PID 1, the fixed environment, the mounts
// below the data directory, the limits, no capability, no new privileges, no health check.
func (e *Executor) spec(assignment Assignment, box *sandbox, labels map[string]string) ContainerSpec {
	mounts := []Mount{
		{Source: filepath.Join(box.directory, "workspace"), Target: "/workspace"},
		{Source: filepath.Join(box.directory, "socket"), Target: "/run/builder", ReadOnly: true},
		{Source: e.options.RunnerBinary, Target: "/opt/builder/builder", ReadOnly: true},
	}
	for _, name := range e.options.Caches { // M1's directories, as M1 mounts them (B90, B12)
		mounts = append(mounts, Mount{Source: filepath.Join(e.options.DataDirectory, "cache", assignment.Project.String(), name), Target: "/cache/" + name})
	}
	return ContainerSpec{
		Name: sandboxName(assignment.Sandbox), Image: assignment.Image, Labels: labels, User: "1000:1000",
		Entrypoint: []string{"/opt/builder/builder", "runner"}, Mounts: mounts, Network: box.network,
		Env: []string{
			"HOME=/home/builder", "TZ=UTC", "CI=true", "GOCACHE=/cache/go-build", "GOMODCACHE=/cache/go-mod",
			"BUN_INSTALL_CACHE_DIR=/cache/bun", "GOLANGCI_LINT_CACHE=/cache/golangci-lint",
		},
		CPUs: assignment.Limits.CPUs, Memory: assignment.Limits.Memory, Processes: assignment.Limits.Processes,
	}
}

// remove ends the runner's session and removes the container and the network at once (B88: the
// verdict does not wait for the removal).
func (e *Executor) remove(ctx context.Context, box *sandbox) {
	if box.session != nil {
		_ = box.session.Close()
	}
	if box.container != "" {
		e.mutex.Lock()
		delete(e.died, box.container)
		e.mutex.Unlock()
		_ = e.options.Runtime.RemoveContainer(ctx, box.container)
	}
	if box.network != "" {
		_ = e.options.Runtime.RemoveNetwork(ctx, box.network)
	}
}

// supervise gives the runner its job and follows it to the command's end, then reads the evidence
// (B87, B88).
func (e *Executor) supervise(ctx context.Context, box *sandbox, assignment Assignment) (Evidence, *following) {
	if _, err := box.session.Accept(ctx, time.Now().Add(connectTimeout)); err != nil {
		return e.ended(ctx, box), nil
	}
	if err := box.session.Send(protocol.Job{Command: assignment.Command, Environment: assignment.Environment}); err != nil {
		return e.ended(ctx, box), nil
	}
	follow := &following{executor: e, box: box, assignment: assignment}
	return follow.run(ctx), follow
}

// ended is the evidence of a runner that ended before `exited`: the runtime's word on memory, if
// its container's end came with it (B88).
func (e *Executor) ended(ctx context.Context, box *sandbox) Evidence {
	evidence := Evidence{}
	select {
	case died := <-box.died:
		evidence.RuntimeOOM = died.OOM
	default:
	}
	if box.container != "" {
		if state, err := e.options.Runtime.InspectContainer(ctx, box.container); err == nil && state.OOMKilled {
			evidence.RuntimeOOM = true
		}
	}
	return evidence
}

// following is one command followed from its job to its end.
type following struct {
	executor   *Executor
	box        *sandbox
	assignment Assignment
	startedAt  time.Time
	exitedAt   time.Time
	timedOut   bool
}

// run waits for the command's end: `failed`, `exited`, the runner's end, the timeout's stop and
// the bound after it (B88).
func (f *following) run(ctx context.Context) Evidence {
	var timeout <-chan time.Time
	var reportBy <-chan time.Time
	session := f.box.session
	for {
		select {
		case message := <-session.Messages():
			switch typed := message.(type) {
			case protocol.Started:
				f.startedAt = typed.At
				timer := time.NewTimer(f.assignment.Timeout)
				defer timer.Stop()
				timeout = timer.C
			case protocol.Failed:
				return Evidence{Failed: &typed.Reason}
			case protocol.Output:
				f.executor.options.Output(f.assignment.Run, typed)
			case protocol.Exited:
				f.exitedAt = typed.At
				evidence := f.executor.collect(ctx, f.box, typed)
				evidence.TimedOut, evidence.Timeout = f.timedOut, f.assignment.Timeout
				return evidence
			}
		case <-timeout:
			timeout, f.timedOut = nil, true
			_ = session.Send(protocol.Stop{GraceSeconds: int(stopGrace / time.Second)})
			timer := time.NewTimer(stopGrace + drainBound + reportAfter)
			defer timer.Stop()
			reportBy = timer.C
		case <-reportBy:
			evidence := f.executor.ended(ctx, f.box)
			evidence.NoReport = true
			return evidence
		case <-session.Ended():
			return f.executor.drained(ctx, f)
		case <-ctx.Done():
			return Evidence{Stopped: true}
		}
	}
}

// drained reads what the runner sent before its connection ended: an `exited` already in the
// queue still counts (B88's order), else the runner ended.
func (e *Executor) drained(ctx context.Context, follow *following) Evidence {
	for {
		select {
		case message := <-follow.box.session.Messages():
			if exited, isExited := message.(protocol.Exited); isExited {
				follow.exitedAt = exited.At
				evidence := e.collect(ctx, follow.box, exited)
				evidence.TimedOut, evidence.Timeout = follow.timedOut, follow.assignment.Timeout
				return evidence
			}
			if output, isOutput := message.(protocol.Output); isOutput {
				e.options.Output(follow.assignment.Run, output)
			}
		default:
			return e.ended(ctx, follow.box)
		}
	}
}

// collect reads the evidence after `exited` in B88's order: the cgroup's processes and its
// oom_kill counter, then the probe; one entry and an echo within echoTimeout is the fast path,
// anything else the slow one.
func (e *Executor) collect(ctx context.Context, box *sandbox, exited protocol.Exited) Evidence {
	evidence := Evidence{Exited: &Exited{Status: exited.Status}}
	processes, processesErr := e.options.Cgroups.Processes(box.container)
	kills, killsErr := e.options.Cgroups.OOMKills(box.container)
	switch {
	case killsErr == nil:
		evidence.Memory = MemoryRead{Read: true, OOMKills: kills}
	case errors.Is(killsErr, ErrCgroupGone):
		evidence.Memory = MemoryRead{Gone: true}
	}
	if processesErr == nil && processes == 1 && e.echoes(box.session) {
		return evidence // the one entry was PID 1, alive after the reads
	}
	return e.slowPath(ctx, box, evidence)
}

// echoes sends the runner a probe and says whether it echoed the nonce within echoTimeout.
func (e *Executor) echoes(session *Session) bool {
	nonce := rand.Uint64() //nolint:gosec // G404: a nonce that tells echoes apart, no secret
	if session.Send(protocol.Probe{Nonce: nonce}) != nil {
		return false
	}
	timer := time.NewTimer(echoTimeout)
	defer timer.Stop()
	for {
		select {
		case message := <-session.Messages():
			if echo, isEcho := message.(protocol.Echo); isEcho && echo.Nonce == nonce {
				return true
			}
		case <-session.Ended():
			return false
		case <-timer.C:
			return false
		}
	}
}

// slowPath kills the container, waits for its end and adds the runtime's word on memory (B88):
// the counter read before the kill stays decisive above 0.
func (e *Executor) slowPath(ctx context.Context, box *sandbox, evidence Evidence) Evidence {
	_ = e.options.Runtime.KillContainer(ctx, box.container)
	bound := time.NewTimer(endTimeout)
	defer bound.Stop()
	select {
	case died := <-box.died:
		evidence.RuntimeOOM = evidence.RuntimeOOM || died.OOM
	case <-bound.C:
	case <-ctx.Done():
		evidence.Stopped = true
		return evidence
	}
	state, err := e.options.Runtime.InspectContainer(ctx, box.container)
	switch {
	case err != nil || state.Running:
		evidence.EventsLost = true // its end cannot be established (B88)
	case state.OOMKilled:
		evidence.RuntimeOOM = true
	}
	return evidence
}
