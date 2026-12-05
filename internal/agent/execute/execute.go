package execute

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/engine"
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
	// sendTimeout bounds a frame's write to the runner: one that stopped reading is lost (B87).
	sendTimeout = 5 * time.Second
	// startTimeout bounds the wait between the job and the runner's `started` or `failed`.
	startTimeout = 30 * time.Second
	// releaseAttempts and releaseBackoff bound a release's removals, each bounded by the engine;
	// a release still failing then is the caller's to retry, its slot occupied (B86, B90).
	releaseAttempts = 3
	releaseBackoff  = time.Second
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
// Labels, optional, go on every container and network besides the sandbox's own (a test suite's).
type Options struct {
	DataDirectory string
	Instance      string
	RunnerBinary  string
	Runtime       Runtime
	Cgroups       CgroupReader
	Checkout      func(ctx context.Context, assignment Assignment, workspace string) error
	Output        func(run uuid.UUID, data []byte)
	Labels        map[string]string

	// startTimeout and releaseBackoff are startTimeout's and releaseBackoff's values; the tests
	// shorten them (export_test.go).
	startTimeout   time.Duration
	releaseBackoff time.Duration
}

// Executor executes assignments in cold sandboxes (B86 to B90).
type Executor struct {
	options Options

	mutex sync.Mutex
	boxes map[string]*sandbox // by container id: where the agent's one event stream routes
	held  map[string]bool     // by sandbox id, from the start of prepare to a complete release
}

// New checks the options.
func New(options Options) (*Executor, error) {
	if options.DataDirectory == "" || options.Instance == "" || options.RunnerBinary == "" || options.Runtime == nil ||
		options.Cgroups == nil || options.Checkout == nil {
		return nil, errors.New("execute: DataDirectory, Instance, RunnerBinary, Runtime, Cgroups and Checkout are required")
	}
	if options.Output == nil {
		options.Output = func(uuid.UUID, []byte) {}
	}
	options.startTimeout = cmp.Or(options.startTimeout, startTimeout)
	options.releaseBackoff = cmp.Or(options.releaseBackoff, releaseBackoff)
	return &Executor{options: options, boxes: map[string]*sandbox{}, held: map[string]bool{}}, nil
}

// ContainerDied hands a die event of a container the agent watches to its execution; the agent's
// event stream calls it and it returns at once. A second end of one container is the first.
func (e *Executor) ContainerDied(containerID string) {
	if box := e.box(containerID); box != nil {
		box.end()
	}
}

// ContainerOOM records the runtime's oom event of a container the agent watches (B88): evidence of
// a kill for memory, never the container's end.
func (e *Executor) ContainerOOM(containerID string) {
	if box := e.box(containerID); box != nil {
		box.oom.Store(true)
	}
}

func (e *Executor) box(containerID string) *sandbox {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return e.boxes[containerID]
}

// Resync asks the runtime for every container an execution waits on and hands the ended ones their
// end: the daemon drops events silently, so the agent calls it each time its event stream opened
// again (B88). An end handed twice is handed once.
func (e *Executor) Resync(ctx context.Context) {
	e.mutex.Lock()
	boxes := make([]*sandbox, 0, len(e.boxes))
	for _, box := range e.boxes {
		boxes = append(boxes, box)
	}
	e.mutex.Unlock()
	for _, box := range boxes {
		state, err := e.options.Runtime.InspectContainer(ctx, box.container)
		switch {
		case errors.Is(err, engine.ErrNotFound): // removed behind the agent's back: ended
			box.end()
		case err != nil:
		case !state.Running && !state.FinishedAt.IsZero(): // one created and not started yet has no end time
			if state.OOMKilled {
				box.oom.Store(true)
			}
			box.end()
		}
	}
}

// RemoveLeftovers removes every container and network of the agent's instance and every sandbox
// directory that no execution of this executor holds: what an agent that crashed or was killed
// left behind (B86). The agent calls it once its hello was written (the socket's Greeted) and
// before any execution starts: it advertises capacity 0 until a call answered nil. As a second
// safeguard only, a sandbox is held from the start of its prepare, before it creates anything,
// and the held set is read after the listings. Each leftover sandbox
// goes in the release's order, its container, then its network, then its directory, and a step
// that fails keeps the ones after it for the next call.
func (e *Executor) RemoveLeftovers(ctx context.Context) error {
	containers, err := e.options.Runtime.ListOwnContainers(ctx)
	if err != nil {
		return fmt.Errorf("list the leftover containers: %w", err)
	}
	networks, err := e.options.Runtime.ListOwnNetworks(ctx)
	if err != nil {
		return fmt.Errorf("list the leftover networks: %w", err)
	}
	directory := filepath.Join(e.options.DataDirectory, "agent", "sandboxes")
	entries, err := os.ReadDir(directory)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("list the leftover sandbox directories: %w", err)
	}
	leftovers := map[string]*leftover{} // by sandbox id; "" for a resource without the label
	leftoverOf := func(sandboxID string) *leftover {
		if leftovers[sandboxID] == nil {
			leftovers[sandboxID] = &leftover{}
		}
		return leftovers[sandboxID]
	}
	for _, container := range containers {
		leftoverOf(container.Labels["builder.sandbox"]).containers = append(leftoverOf(container.Labels["builder.sandbox"]).containers, container.ID)
	}
	for _, network := range networks {
		leftoverOf(network.Labels["builder.sandbox"]).networks = append(leftoverOf(network.Labels["builder.sandbox"]).networks, network.Name)
	}
	for _, entry := range entries {
		leftoverOf(entry.Name()).directory = filepath.Join(directory, entry.Name())
	}
	e.mutex.Lock()
	for sandboxID := range e.held {
		delete(leftovers, sandboxID)
	}
	e.mutex.Unlock()
	var errs []error
	for _, left := range leftovers {
		errs = append(errs, e.removeLeftover(ctx, left))
	}
	return errors.Join(errs...)
}

// leftover is what a sandbox of an earlier agent left.
type leftover struct {
	containers []string
	networks   []string
	directory  string
}

func (e *Executor) removeLeftover(ctx context.Context, left *leftover) error {
	for _, container := range left.containers {
		if err := e.options.Runtime.RemoveContainer(ctx, container); err != nil {
			return fmt.Errorf("remove the leftover container %s: %w", container, err)
		}
	}
	for _, network := range left.networks {
		if err := e.options.Runtime.RemoveNetwork(ctx, network); err != nil {
			return fmt.Errorf("remove the leftover network %s: %w", network, err)
		}
	}
	if left.directory != "" {
		if err := removeTree(left.directory); err != nil {
			return fmt.Errorf("remove the leftover sandbox directory: %w", err)
		}
	}
	return nil
}

// Result is an execution's end: its outcome by B88, and when the runner acknowledged the
// command's start, if it did.
type Result struct {
	Outcome model.Outcome
	// Digest is the id of the image the sandbox ran, the assignment's (B74, B91); LogBytes the
	// length of the command's output handed to Options.Output, `finished`'s logBytes (B89).
	Digest   string
	LogBytes int64
	Stages   Stages
	release  func(ctx context.Context) error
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

// Release lets the runner go and removes the sandbox (B88): after the verdict was saved and
// `finished` sent, never before; the verdict does not wait for the removal. It removes the
// container, its network and its directory on a context of its own, the caller's end does not
// cut it short, each removal bounded and tried releaseAttempts times. An error leaves what was
// not removed recorded: the caller keeps the slot occupied and calls Release again, and writes
// B84's release file only after a Release that answered nil (B86, B90).
func (r Result) Release(ctx context.Context) error {
	if r.release == nil {
		return nil
	}
	return r.release(ctx)
}

// Execute runs the assignment in a cold sandbox and decides its outcome (B88): prepared, the job
// sent, the evidence of its end read. A sandbox that could not be prepared is `errored`. The
// caller saves the outcome, sends `finished`, then calls Result.Release.
func (e *Executor) Execute(ctx context.Context, assignment Assignment) Result {
	box, err := e.prepare(ctx, assignment)
	result := Result{Digest: assignment.Image}
	if box != nil {
		result.release = func(ctx context.Context) error { return e.release(ctx, box) }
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
		result.LogBytes = follow.logBytes
	}
	return result
}

// sandbox is one prepared sandbox. Its names and its container's id are set while it is
// prepared, before the event stream can route to it, and never change; what its release removed
// is recorded apart, under releasing.
type sandbox struct {
	id        string
	directory string
	// network and containerName are recorded before their create: a create whose answer was lost
	// may still have made them, so the release removes them by name (B90); container is the id.
	network       string
	containerName string
	container     string
	session       *Session
	claimed       time.Time

	releasing                                          sync.Mutex
	containerRemoved, networkRemoved, directoryRemoved bool

	died    chan struct{} // closed at the container's end as the runtime told it
	dieOnce sync.Once
	oom     atomic.Bool // the runtime's oom event came
}

// newSandbox holds the sandbox from now on: RemoveLeftovers leaves it alone until its release
// removed everything.
func (e *Executor) newSandbox(id uuid.UUID) *sandbox {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.held[id.String()] = true
	return &sandbox{
		id: id.String(), directory: filepath.Join(e.options.DataDirectory, "agent", "sandboxes", id.String()), died: make(chan struct{}),
	}
}

func (s *sandbox) end() { s.dieOnce.Do(func() { close(s.died) }) }

// Names of a sandbox's resources carry its id, never reused (B90).
func sandboxName(id uuid.UUID) string { return "builder-sandbox-" + id.String() }

// prepare lays out the sandbox's directory, listens for its runner, checks out its workspace and
// creates and starts its network and container.
func (e *Executor) prepare(ctx context.Context, assignment Assignment) (*sandbox, error) {
	box := e.newSandbox(assignment.Sandbox)
	for _, directory := range []string{"socket", "workspace"} {
		if err := os.MkdirAll(filepath.Join(box.directory, directory), 0o755); err != nil { //nolint:gosec // G301: the sandbox's user reads them
			return box, err
		}
	}
	session, err := Listen(filepath.Join(box.directory, "socket", "agent.sock"))
	if err != nil {
		return box, err
	}
	box.session = session
	if err := e.options.Checkout(ctx, assignment, filepath.Join(box.directory, "workspace")); err != nil {
		return box, fmt.Errorf("check out the workspace: %w", err)
	}
	for _, cache := range model.SandboxCaches { // the sandbox's user writes them, as M1's (B70)
		if err := os.MkdirAll(e.cacheDirectory(assignment.Project, cache), 0o750); err != nil {
			return box, fmt.Errorf("the cache %s: %w", cache.Name, err)
		}
	}
	labels := e.labels(assignment)
	box.network = sandboxName(assignment.Sandbox)
	if err := e.options.Runtime.CreateNetwork(ctx, box.network, labels); err != nil {
		return box, err
	}
	box.containerName = sandboxName(assignment.Sandbox)
	id, err := e.options.Runtime.CreateContainer(ctx, e.spec(assignment, box, labels))
	if err != nil {
		return box, err
	}
	box.container = id
	e.mutex.Lock()
	e.boxes[id] = box
	e.mutex.Unlock()
	if err := e.options.Runtime.StartContainer(ctx, id); err != nil {
		return box, err
	}
	box.claimed = time.Now()
	return box, nil
}

// labels are a sandbox's container's and network's (B90): the agent's event stream and its listing
// find them by builder.agent.
func (e *Executor) labels(assignment Assignment) map[string]string {
	labels := maps.Clone(e.options.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels["builder.sandbox"], labels["builder.agent"], labels["builder.project"] = assignment.Sandbox.String(), e.options.Instance, assignment.Project.String()
	return labels
}

// spec is the sandbox's container (B90): the runner as PID 1, the fixed environment, the mounts
// below the data directory, the limits, no capability, no new privileges, no health check.
func (e *Executor) spec(assignment Assignment, box *sandbox, labels map[string]string) engine.ContainerSpec {
	mounts := []engine.Mount{
		{Source: filepath.Join(box.directory, "workspace"), Target: "/workspace"},
		{Source: filepath.Join(box.directory, "socket"), Target: "/run/builder", ReadOnly: true},
		{Source: e.options.RunnerBinary, Target: "/opt/builder/builder", ReadOnly: true},
	}
	environment := []string{"HOME=/home/builder", "TZ=UTC", "CI=true"}
	for _, cache := range model.SandboxCaches { // M1's directories, as M1 mounts them (B90, B70)
		mounts = append(mounts, engine.Mount{Source: e.cacheDirectory(assignment.Project, cache), Target: "/cache/" + cache.Name})
		environment = append(environment, cache.Variable+"=/cache/"+cache.Name)
	}
	return engine.ContainerSpec{
		Name: box.containerName, Image: assignment.Image, Labels: labels, User: "1000:1000",
		Entrypoint: []string{"/opt/builder/builder", "runner"}, Mounts: mounts, Network: box.network, Env: environment,
		CPUs: assignment.Limits.CPUs, Memory: assignment.Limits.Memory, Processes: assignment.Limits.Processes,
	}
}

// cacheDirectory is a project's directory of one cache below the data directory.
func (e *Executor) cacheDirectory(project uuid.UUID, cache model.Cache) string {
	return filepath.Join(e.options.DataDirectory, "cache", project.String(), cache.Name)
}

// release lets the runner go, ends its session and removes the sandbox, retried (Result.Release).
// The removals run on a context the caller's end does not cut (B86: the stopping agent removes);
// the caller's end only ends the wait between attempts.
func (e *Executor) release(ctx context.Context, box *sandbox) error {
	box.releasing.Lock()
	defer box.releasing.Unlock()
	removing := context.WithoutCancel(ctx)
	if box.session != nil {
		_ = box.session.Send(protocol.Release{}, time.Now().Add(sendTimeout)) // the runner may be gone already
		_ = box.session.Close()
	}
	var err error
	for attempt := range releaseAttempts {
		if attempt > 0 {
			backoff := time.NewTimer(e.options.releaseBackoff << (attempt - 1))
			select {
			case <-backoff.C:
			case <-ctx.Done():
				backoff.Stop()
				return err // the caller retries later, or the next agent's RemoveLeftovers
			}
		}
		if err = e.remove(removing, box); err == nil {
			return nil
		}
	}
	return err
}

// remove removes what is left of the sandbox: its container (by its id, or by its name when its
// create's answer was lost), then its network, then its directory; each is forgotten only once
// it is gone.
func (e *Executor) remove(ctx context.Context, box *sandbox) error {
	if target := cmp.Or(box.container, box.containerName); target != "" && !box.containerRemoved {
		if err := e.options.Runtime.RemoveContainer(ctx, target); err != nil {
			return fmt.Errorf("remove the sandbox's container: %w", err)
		}
		e.mutex.Lock()
		delete(e.boxes, box.container)
		e.mutex.Unlock()
		box.containerRemoved = true
	}
	if box.network != "" && !box.networkRemoved {
		if err := e.options.Runtime.RemoveNetwork(ctx, box.network); err != nil {
			return fmt.Errorf("remove the sandbox's network: %w", err)
		}
		box.networkRemoved = true
	}
	if !box.directoryRemoved {
		if err := removeTree(box.directory); err != nil {
			return fmt.Errorf("remove the sandbox's directory: %w", err)
		}
		box.directoryRemoved = true
	}
	e.mutex.Lock()
	delete(e.held, box.id)
	e.mutex.Unlock()
	return nil
}

// removeTree removes a sandbox's directory whatever its job left in it (B90). The job runs as the
// agent's uid 1000, so it can leave directories without permission (`chmod 000`, `chmod -R a-w`,
// a Go module cache) and a tree deeper than PATH_MAX, where every call by path fails. So nothing
// here works by a path longer than two names: the tree is flattened into its root. Each directory
// at the top is given u+rwx, its entries moved up into the top under fresh names (a directory
// among them given u+rwx first, as moving it needs), and it is removed once empty; files and
// links go at once, a link never followed. Only the top and one directory are open at a time.
// The job is gone by then: its container was removed first.
func removeTree(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return os.Remove(path)
	}
	if err := os.Chmod(path, 0o700); err != nil { //nolint:gosec // G302: the agent's own directory, about to be removed
		return err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return err
	}
	err = flatten(root)
	err = errors.Join(err, root.Close())
	if err != nil {
		return fmt.Errorf("remove %s: %w", path, err)
	}
	return os.Remove(path)
}

// listBatch bounds the entries a removal lists at once: a directory of millions costs no more
// memory than this many entries.
const listBatch = 1024

// flatten empties the root: see removeTree. Each round lists at most listBatch entries of the top
// and handles them: a file or a link removed, a directory emptied into the top and removed. Every
// round removes at least one entry of the tree and moving adds none, so the rounds end with the
// top empty.
func flatten(root *os.Root) error {
	hoist := &hoister{root: root}
	for {
		entries, err := readBatch(root, ".")
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return nil
		}
		for _, entry := range entries {
			if !entry.IsDir() { // a file or a link: the link itself goes
				err = root.Remove(entry.Name())
			} else {
				err = hoist.empty(entry.Name())
			}
			if err != nil && !errors.Is(err, os.ErrNotExist) { // a hoisted entry the batch named may be gone
				return err
			}
		}
	}
}

// hoister moves a directory's entries up into the root under fresh names.
type hoister struct {
	root    *os.Root
	hoisted int
}

// empty gives the directory at the top u+rwx, moves its entries up, a batch at a time, and removes
// it.
func (h *hoister) empty(directory string) error {
	if err := h.root.Chmod(directory, 0o700); err != nil {
		return err
	}
	for {
		children, err := readBatch(h.root, directory)
		if err != nil {
			return err
		}
		if len(children) == 0 {
			return h.root.Remove(directory)
		}
		for _, child := range children {
			if err := h.up(directory+"/"+child.Name(), child.IsDir()); err != nil {
				return err
			}
		}
	}
}

// up moves one entry into the top under a fresh name; a directory is given u+rwx first, as moving
// it rewrites its "..".
func (h *hoister) up(inner string, isDirectory bool) error {
	if isDirectory {
		if err := h.root.Chmod(inner, 0o700); err != nil {
			return err
		}
	}
	name, err := h.fresh()
	if err != nil {
		return err
	}
	return h.root.Rename(inner, name)
}

// fresh is a name nothing at the top has.
func (h *hoister) fresh() (string, error) {
	for {
		h.hoisted++
		name := ".removing-" + strconv.Itoa(h.hoisted)
		if _, err := h.root.Lstat(name); errors.Is(err, os.ErrNotExist) {
			return name, nil
		} else if err != nil {
			return "", err
		}
	}
}

// readBatch lists at most listBatch entries of a directory of the root, never following a link;
// the directory is opened afresh each time, so entries moved or removed meanwhile are not reread.
func readBatch(root *os.Root, name string) ([]os.DirEntry, error) {
	directory, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	entries, err := directory.ReadDir(listBatch)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return entries, errors.Join(err, directory.Close())
}

// supervise gives the runner its job and follows it to the command's end, then reads the evidence
// (B87, B88).
func (e *Executor) supervise(ctx context.Context, box *sandbox, assignment Assignment) (Evidence, *following) {
	if _, err := box.session.Accept(ctx, time.Now().Add(connectTimeout)); err != nil {
		return e.ended(ctx, box), nil
	}
	if err := box.session.Send(protocol.Job{Command: assignment.Command, Environment: assignment.Environment}, time.Now().Add(sendTimeout)); err != nil {
		return e.ended(ctx, box), nil
	}
	follow := &following{executor: e, box: box, assignment: assignment}
	return follow.run(ctx), follow
}

// ended is the evidence of a runner that ended before `exited`: the runtime's word on memory, if
// its container's end came with it (B88).
func (e *Executor) ended(ctx context.Context, box *sandbox) Evidence {
	evidence := Evidence{RuntimeOOM: box.oom.Load()}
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
	logBytes   int64
}

// output hands the command's output on and counts it.
func (f *following) output(data protocol.Output) {
	f.logBytes += int64(len(data))
	f.executor.options.Output(f.assignment.Run, data)
}

// run waits for the command's end: `failed`, `exited`, the runner's end, the timeout's stop and
// the bound after it (B88).
func (f *following) run(ctx context.Context) Evidence {
	var timeout <-chan time.Time
	var reportBy <-chan time.Time
	startBy := time.NewTimer(f.executor.options.startTimeout)
	defer startBy.Stop()
	starting := startBy.C
	session := f.box.session
	for {
		select {
		case message := <-session.Messages():
			switch typed := message.(type) {
			case protocol.Started:
				starting = nil
				f.startedAt = typed.At
				timer := time.NewTimer(f.assignment.Timeout)
				defer timer.Stop()
				timeout = timer.C
			case protocol.Failed:
				return Evidence{Failed: &typed.Reason}
			case protocol.Output:
				f.output(typed)
			case protocol.Exited:
				f.exitedAt = typed.At
				evidence := f.executor.collect(ctx, f.box, typed)
				evidence.TimedOut, evidence.Timeout = f.timedOut, f.assignment.Timeout
				return evidence
			}
		case <-timeout:
			timeout, f.timedOut = nil, true
			_ = session.Send(protocol.Stop{GraceSeconds: int(stopGrace / time.Second)}, time.Now().Add(sendTimeout))
			timer := time.NewTimer(stopGrace + drainBound + reportAfter)
			defer timer.Stop()
			reportBy = timer.C
		case <-reportBy:
			evidence := f.executor.ended(ctx, f.box)
			evidence.NoReport = true
			return evidence
		case <-starting:
			evidence := f.executor.ended(ctx, f.box)
			evidence.NoStart = true
			return evidence
		case <-f.box.died:
			return f.executor.untilEnded(ctx, f)
		case <-session.Ended():
			return f.executor.drained(ctx, f)
		case <-ctx.Done():
			return Evidence{Stopped: true}
		}
	}
}

// untilEnded follows a runner whose container ended before `exited` (B88): what it sent up to its
// end still counts, so its frames are consumed, an `exited` among them collected, until its
// connection ended or drainBound passed; the reader never stalls on a full queue meanwhile.
func (e *Executor) untilEnded(ctx context.Context, follow *following) Evidence {
	bound := time.NewTimer(drainBound)
	defer bound.Stop()
	for {
		select {
		case message := <-follow.box.session.Messages():
			if evidence, done := e.take(ctx, follow, message); done {
				return evidence
			}
		case <-follow.box.session.Ended():
			return e.drained(ctx, follow)
		case <-bound.C:
			return e.drained(ctx, follow)
		case <-ctx.Done():
			return Evidence{Stopped: true}
		}
	}
}

// take handles one frame after the runner's end: `exited` is collected, output handed on.
func (e *Executor) take(ctx context.Context, follow *following, message protocol.Message) (Evidence, bool) {
	switch typed := message.(type) {
	case protocol.Exited:
		follow.exitedAt = typed.At
		evidence := e.collect(ctx, follow.box, typed)
		evidence.TimedOut, evidence.Timeout = follow.timedOut, follow.assignment.Timeout
		return evidence, true
	case protocol.Output:
		follow.output(typed)
	}
	return Evidence{}, false
}

// drained reads what the runner sent before its connection ended: an `exited` already in the
// queue still counts (B88's order), else the runner ended.
func (e *Executor) drained(ctx context.Context, follow *following) Evidence {
	for {
		select {
		case message := <-follow.box.session.Messages():
			if evidence, done := e.take(ctx, follow, message); done {
				return evidence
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
		// the one entry was PID 1, alive after the reads; the runtime's oom event, read now, just
		// before the verdict, decides on this path too (B88)
		evidence.RuntimeOOM = box.oom.Load()
		return evidence
	}
	return e.slowPath(ctx, box, evidence)
}

// echoes sends the runner a probe and says whether it echoed the nonce within echoTimeout.
func (e *Executor) echoes(session *Session) bool {
	nonce := rand.Uint64()              //nolint:gosec // G404: a nonce that tells echoes apart, no secret
	timer := time.NewTimer(echoTimeout) // counted from before the write: a stalled write uses it up
	defer timer.Stop()
	if session.Send(protocol.Probe{Nonce: nonce}, time.Now().Add(echoTimeout)) != nil {
		return false
	}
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
	case <-box.died:
	case <-bound.C:
	case <-ctx.Done():
		evidence.Stopped = true
		return evidence
	}
	evidence.RuntimeOOM = evidence.RuntimeOOM || box.oom.Load()
	state, err := e.options.Runtime.InspectContainer(ctx, box.container)
	switch {
	case err != nil || state.Running:
		evidence.EventsLost = true // its end cannot be established (B88)
	case state.OOMKilled:
		evidence.RuntimeOOM = true
	}
	return evidence
}
