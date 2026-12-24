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
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/cgroup"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/homecopy"
	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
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
	// slowStart is the container start that is said on an event of its own.
	slowStart = 10 * time.Second
	// releaseAttempts and releaseBackoff bound a release's removals, each bounded by the engine;
	// a release still failing then is the caller's to retry, its slot occupied (B86, B90).
	releaseAttempts = 3
	releaseBackoff  = time.Second
	// killBound bounds each call of a stopped execution's kill and its confirmation: the
	// runtime's worst measured call (B85); killBackoffFirst and killBackoffCap the wait between
	// attempts.
	killBound        = 21 * time.Second
	killBackoffFirst = 100 * time.Millisecond
	killBackoffCap   = 5 * time.Second
	// endTimeout bounds the slow path's wait for a killed container's die event; the runtime's
	// worst measured lag is 21 s (B85), beyond it the container's state decides.
	endTimeout = 30 * time.Second
)

// Assignment is a run as the agent executes it: its fence, a sandbox id of its own (never reused,
// B90), the commit and tree its workspace is checked out at (B69, B92), the image's reference
// (the executor looks its id up and creates the sandbox from the id, never the reference, B74,
// B91), the command, its timeout and the job's environment (B87). Started, optional, is told the
// runner's acknowledgement of exec (`started.at`) when it comes; it runs in the execution's
// supervision and must return at once.
type Assignment struct {
	ID      uuid.UUID
	Fence   int64
	Project uuid.UUID
	Sandbox uuid.UUID
	Commit  string
	Tree    string
	Image   string
	// Digest is the image's id the run's manifest binds it to (B83), empty for whatever the
	// runtime reads for Image: a runtime that reads another refuses the run, Result.Stale.
	Digest string
	// Inputs are files the agent places into the sandbox's /opt/builder/inputs before the job, read
	// only there (B123): a unit's test binary, the build's plan.
	Inputs  []Input
	Command []string
	Timeout time.Duration
	// budget is what is left of Timeout for a second execution, 0 for the whole; resolved the
	// image's id the first one ran, which the second runs without looking it up again.
	budget   time.Duration
	resolved string
	// Environment is added to the sandbox's fixed one for the job alone, in its job frame (B87): a
	// unit run's frozen Go environment (B120) never reaches the container's.
	Environment []string
	// Directory is where the job runs, a clean path relative to /workspace, empty for /workspace;
	// the runner refuses any other (B130).
	Directory string
	Limits    Limits
	Started   func(at time.Time)
	// PrepareBy, if set, bounds the sandbox's preparation (B85: the agent's budget before the
	// command, which its fetch shares, B92); a preparation past it is errored.
	PrepareBy time.Time
	// Output, optional, is told every piece of the command's output in order, as the runner's pipe
	// gave it, before the log's bound cuts anything (a unit's test2json stream, B123), and answers
	// what the log takes of it (a unit's plain test text); it runs in the execution's supervision and
	// must not hold it up.
	Output func(data []byte) []byte
	// Again, optional, is how the job is run once more when its sandbox ended killed for memory.
	Again *Again
}

// Again is a job's second execution after a kill for memory (B120): Command in a fresh sandbox,
// within what the first left of the timeout, Note a line of the log between the two. Only the
// second one's outcome is the run's.
type Again struct {
	Command []string
	Note    string
}

// Pin names the objects of this assignment's fence in the agent's object store (B92): a pair's
// unpin still queued never takes the pin of the assignment's next fence.
func (a Assignment) Pin() string { return a.ID.String() + "-" + strconv.FormatInt(a.Fence, 10) }

// Limits are a sandbox's limits (B90).
type Limits struct {
	CPUs      float64
	Memory    int64
	Processes int64
	Tmpfs     int64 // the tmpfs at /tmp, within Memory; 0 for none (B90)
}

// Options are an Executor's dependencies; every field but Labels is required. DataDirectory is
// the shared root of B80, Instance the agent's (the label of its containers, B90), RunnerBinary the
// agent's binary under the data directory, mounted read-only as the runner (B87). Logs keeps every
// run's log, rooted at `<data>/agent`: the command's output goes into `<data>/agent/runs/<run
// id>/log` with B71's bound, the original the relay copies to the leader (B89). Checkout is the
// workspace's checkout, see Checkout. Labels, optional, go on every container and network besides
// the sandbox's own (a test suite's).
type Options struct {
	DataDirectory string
	Instance      string
	RunnerBinary  string
	Runtime       Runtime
	Cgroups       CgroupReader
	// Evidence, optional, replaces the host's reading of a sandbox's cgroup (B148): RunnersWord
	// where the agent's host has no cgroup of it. Cgroups is then not required.
	Evidence EvidenceSource
	Logs     *runlog.Logs
	Checkout Checkout
	Labels   map[string]string
	// Registerer and Namespace, optional together, take the executor's metrics.
	Registerer prometheus.Registerer
	Namespace  string
	// Shutdown ends with the agent's shutdown: a release's removals run on it, detached from the
	// caller's cancel (B86). Required, so production cannot forget the bound; a test that wants no
	// bound passes context.Background() explicitly.
	Shutdown context.Context //nolint:containedctx // the host's lifetime, the one bound of every removal
	// Emitter, optional, says each failed kill of a stopped execution and each container start
	// longer than slowStart on a wide event.
	Emitter wideevent.Emitter
	// CacheProjectMaximumBytes bounds each project's image caches (BoundCaches, B70);
	// imagecache.DefaultProjectMaximumBytes when 0.
	CacheProjectMaximumBytes int64
	// Logged, optional, learns each execution's log: opened (fresh at the run's path) and then ended
	// with the length its outcome names; the log relay copies a pair's log by it (B89).
	Logged LogEvents
	// RuntimeVolume, optional, is a directory on the volume the sandboxes' own layers lie on, where
	// that is another than the data directory's (Docker's): watched beside it (B179).
	RuntimeVolume string

	// startTimeout, releaseBackoff and slowStart are the constants' values; the tests shorten
	// them (export_test.go). openLog opens a run's log, Logs.Create unless a test fails it.
	startTimeout   time.Duration
	releaseBackoff time.Duration
	slowStart      time.Duration
	openLog        func(run uuid.UUID) (logFile, error)
	spaceOf        func(directory string) (datadir.Space, error)
	diskLook       time.Duration
	diedTaken      func() // told when the supervision takes a die event before `exited`; a test's handshake
	// bootID and syncFilesystem are the host's (B177), the tests' seams.
	bootID         func() (string, error)
	syncFilesystem func(directory *os.File) error
}

// Executor executes assignments in cold sandboxes (B86 to B90).
type Executor struct {
	options Options
	metrics *metrics

	mutex   sync.Mutex
	writers map[uuid.UUID]logFile // by run: the logs being written
	boxes   map[string]*sandbox   // by container id: where the agent's one event stream routes
	held    map[string]bool       // by sandbox id, from the start of prepare to a complete release

	neighbours neighbourhood

	cacheUses *imagecache.Uses // the image caches the sandboxes mount, which SweepCaches leaves alone
	// discarding are the paths of the caches moved aside whose removal is under way: two tasks
	// remove caches, and neither takes the other's for an interrupted one's.
	discarding sync.Map
	// cacheBound is each project's bound of its image caches, cacheSizes what BoundCaches measured
	// last.
	cacheBound int64
	cacheSizes imagecache.Sizes
	// cachesUse is what SaveCaches needs, nil until UseCaches marked the caches in use.
	cachesUse *cachesUse
	// listing is the listing of UnusedEntries that was cut short, nil after a whole one.
	listingMutex sync.Mutex
	listing      *listing
}

// New checks the options.
func New(options Options) (*Executor, error) {
	if options.DataDirectory == "" || options.Instance == "" || options.RunnerBinary == "" || options.Runtime == nil ||
		(options.Cgroups == nil && options.Evidence == nil) || options.Logs == nil || options.Checkout == nil || options.Shutdown == nil {
		return nil, errors.New("execute: DataDirectory, Instance, RunnerBinary, Runtime, Cgroups, Logs, Checkout and Shutdown are required")
	}
	if options.Evidence == nil {
		options.Evidence = hostEvidence{options.Cgroups}
	}
	if options.openLog == nil {
		logs := options.Logs
		options.openLog = func(run uuid.UUID) (logFile, error) { return logs.Create(run) }
	}
	if options.bootID == nil {
		options.bootID = hostBootID
	}
	if options.syncFilesystem == nil {
		options.syncFilesystem = syncFilesystemOf
	}
	options.startTimeout = cmp.Or(options.startTimeout, startTimeout)
	options.releaseBackoff = cmp.Or(options.releaseBackoff, releaseBackoff)
	options.slowStart = cmp.Or(options.slowStart, slowStart)
	options.diskLook = cmp.Or(options.diskLook, diskLook)
	if options.spaceOf == nil {
		options.spaceOf = datadir.SpaceOf
	}
	metrics, err := newMetrics(options.Registerer, options.Namespace)
	if err != nil {
		return nil, err
	}
	return &Executor{
		options: options, metrics: metrics, writers: map[uuid.UUID]logFile{}, boxes: map[string]*sandbox{}, held: map[string]bool{},
		cacheUses: imagecache.New(), cacheBound: cmp.Or(options.CacheProjectMaximumBytes, imagecache.DefaultProjectMaximumBytes),
	}, nil
}

// LogEvents are a pair's log as the executor writes it, for the log relay (B89): Opened once its
// fresh log is open at the run's path, Ended once it is closed with the length the outcome names
// (only a durable prefix, 0 when the durable close failed). Every execution ends with Ended, also
// one whose log could not be opened (then without Opened, at 0). Both must return at once.
type LogEvents interface {
	Opened(run uuid.UUID, fence int64)
	Ended(run uuid.UUID, fence int64, size int64)
}

// logFile is a run's log as the executor writes it: runlog's Writer.
type logFile interface {
	Write(data []byte) (int, error)
	Size() int64
	CloseDurably() error
}

// Checkout writes the run's workspace (B69, B92) into workspace, an empty directory (0755) of
// the agent's uid that belongs to the sandbox and goes with its release. It is called once per
// sandbox, after the sandbox's network and before its container, on the execution's context, and
// measured as the stage `checkout` (B99). An error makes the run `errored`: with its own summary
// when it is or wraps a *SummaryError, else "the sandbox could not be prepared: check out the
// workspace: <error>". The workspace writer (W9a) fills it; W8f writes no checkout of its own.
type Checkout func(ctx context.Context, assignment Assignment, workspace string) error

// SummaryError is an error that names the summary of the `errored` verdict it causes, as is: a
// checkout's failure that is the tree's own, for example (B92: "the tree cannot be written: ...",
// "the workspace does not match the tree"). The summary is cut to one line like every other.
type SummaryError struct {
	Summary string
	Err     error
	// Unread is a failure before any object was read: no store is at fault.
	Unread bool
}

func (e *SummaryError) Error() string { return e.Summary + ": " + e.Err.Error() }
func (e *SummaryError) Unwrap() error { return e.Err }

// errStale is a run whose image the runtime reads as another id than its manifest's (B83).
var errStale = errors.New("the image's id is not the manifest's")

// LogBytes is how much of a run's log the agent has written while it executes, 0 for a run it does
// not execute: the hello's `logBytes` of an executing run (B86). It does no I/O.
func (e *Executor) LogBytes(run uuid.UUID) int64 {
	e.mutex.Lock()
	writer := e.writers[run]
	e.mutex.Unlock()
	if writer == nil {
		return 0
	}
	return writer.Size()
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
		case errors.Is(err, containers.ErrNotFound): // removed behind the agent's back: ended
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
// that fails keeps the ones after it for the next call. Orphaned logs go with RemoveOrphanLogs.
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

// RemoveOrphanLogs removes every run's log, and an assignment's results (B123), that no kept outcome names, no execution writes and
// held does not keep (the runs the agent's state machine holds a pair of): an agent that ended
// between a pair's end and its relay's removal left it, and no hook names it again. The agent
// calls it at its start with the leftovers, before it offers a slot (B86, B89). A run's release
// file stays (B84). A build's binaries and plan go with any assignment the agent no longer holds,
// kept outcome or not (B120).
func (e *Executor) RemoveOrphanLogs(held func(run uuid.UUID) bool) error {
	root := filepath.Join(e.options.DataDirectory, "agent", "runs")
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("list the runs' directories: %w", err)
	}
	var errs []error
	for _, entry := range entries {
		run, parseErr := uuid.Parse(entry.Name())
		if !entry.IsDir() || parseErr != nil {
			continue
		}
		e.mutex.Lock()
		_, writing := e.writers[run]
		e.mutex.Unlock()
		directory := filepath.Join(root, entry.Name())
		if !writing && !held(run) {
			errs = append(errs, e.RemoveBuild(run), e.RemovePlan(run), e.RemoveFiles(run))
		}
		if _, err := os.Stat(filepath.Join(directory, outcomeFile)); writing || held(run) || !errors.Is(err, os.ErrNotExist) {
			continue // executing, held by the state machine, or its outcome names it (or cannot be read: kept)
		}
		// an assignment's results without its outcome are an end's between the two writes (B123)
		errs = append(errs, removeDurably(directory, resultsFile), removeDurably(directory, "log"))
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

// Result is an execution's end: its outcome by B88 and its stages (B99).
type Result struct {
	Outcome model.Outcome
	// Outputs is the sandbox's outputs directory, what the job wrote to /opt/builder/outputs: the
	// caller copies from it with CopyOutputs between Execute and Release, which removes it (B123).
	// Empty when the sandbox's directories were never made (its image missing, for example).
	Outputs string
	// Workspace is the sandbox's workspace directory, for CopyDeclared between Execute and Release
	// (B140), empty as Outputs is.
	Workspace string
	// Exited says that the command ended by itself and the runner said so, whatever the verdict.
	Exited bool
	// Digest is the id of the image the sandbox ran, looked up from the assignment's reference
	// (B74, B91), empty when the lookup failed; LogBytes the length of the run's log file, closed
	// with B71's bound applied and synced: `finished`'s logBytes (B89), 0 when the durable close
	// failed, since an outcome names only a durable prefix.
	Digest   string
	LogBytes int64
	Stages   Stages
	// Load is the load on the command (B133), nil when its end was not measured: it did not start,
	// or the runner ended without `exited`.
	Load *model.Load
	// Unprepared is set when the sandbox could not be prepared and the reason may pass elsewhere:
	// the step it failed at. The command never started then.
	Unprepared *model.Unprepared
	// DiskFull says that a volume the sandbox writes to was out of room while the command ran
	// (B179): what its job reports as its own failure may be the disk's.
	DiskFull bool
	// Stale is set when the image's id the runtime read is not the one Assignment.Digest names
	// (B83): the sandbox ran nothing, Digest is the id read, and Outcome says so.
	Stale bool
	// Sandbox is the id of the sandbox the result is of: a second execution has its own.
	Sandbox uuid.UUID
	release func(ctx context.Context) error
	// startedSeen is when the command's start reached the agent, zero for none; timedOut says
	// that the time limit stopped it.
	startedSeen time.Time
	timedOut    bool
}

// Release lets the runner go and removes the sandbox (B88): after the verdict was saved and
// `finished` sent, never before; the verdict does not wait for the removal. It removes the
// container, its network and its directory on the agent's shutdown context (Options.Shutdown),
// detached from the caller's: a cancelled run or the self-fence never cuts a removal short, the
// agent's shutdown does, within its stop's bound (B86). Each removal is bounded and tried
// releaseAttempts times; ctx ends only the wait between attempts. An error leaves what was not
// removed recorded: the caller keeps the slot occupied and calls Release again, or the next
// start's RemoveLeftovers takes it, and writes B84's release file only after a Release that
// answered nil (B86, B90).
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
	e.metrics.executing.Inc()
	defer e.metrics.executing.Dec()
	defer e.neighbours.enter()()
	writer, err := e.freshLog(assignment)
	if err != nil {
		if e.options.Logged != nil {
			e.options.Logged.Ended(assignment.ID, assignment.Fence, 0) // the pair's last word of its log
		}
		result := Result{Outcome: errored("the run's log could not be opened: " + err.Error())}
		if ctx.Err() == nil { // the execution's first write to the disk; a stop's failure says nothing
			result.Unprepared = &model.Unprepared{Stage: model.PreparationDirectory}
		}
		return result
	}
	result, logErr := e.inSandbox(ctx, assignment, writer)
	if runsAgain(ctx, assignment, result) {
		var again error
		result, again = e.again(ctx, assignment, result, writer)
		logErr = errors.Join(logErr, again)
	}
	var closeErr error
	result.LogBytes, closeErr = e.closeLog(assignment, writer)
	if logErr = errors.Join(logErr, closeErr); logErr != nil && result.Outcome.Verdict != model.VerdictErrored {
		result.Outcome = errored("the run's log could not be written: " + logErr.Error())
	}
	return result
}

// inSandbox runs the assignment in one cold sandbox, its output into writer, and answers the
// result with the failures of the log's writes.
func (e *Executor) inSandbox(ctx context.Context, assignment Assignment, writer logFile) (Result, error) {
	result := Result{Sandbox: assignment.Sandbox}
	preparing, endPreparation := ctx, context.CancelFunc(func() {})
	if !assignment.PrepareBy.IsZero() {
		preparing, endPreparation = context.WithDeadline(ctx, assignment.PrepareBy)
	}
	box, err := e.prepare(preparing, assignment, &result.Stages)
	endPreparation()
	if box != nil {
		result.Digest = box.image
		if box.laidOut {
			result.Outputs = filepath.Join(box.directory, outputsDirectory)
			result.Workspace = filepath.Join(box.directory, workspaceDirectory)
		}
		result.release = func(ctx context.Context) error { return e.release(ctx, box) }
	}
	if err != nil {
		result.Outcome = prepareFailed(err)
		result.Stale = errors.Is(err, errStale)
		if ctx.Err() == nil { // a stop's failure says nothing
			result.Unprepared = unpreparedOf(err)
		}
		return result, nil
	}
	var logErr error
	evidence, follow := e.supervise(ctx, box, assignment, writer)
	if evidence.Stopped {
		e.terminate(box) // the self-fence and the stop: the sandbox ends before any log I/O (B85, B86)
	}
	// after the sandbox's end where it was stopped, which no look at a volume may delay; a stopped
	// execution's verdict needs none
	if follow != nil {
		if evidence.Stopped {
			follow.disks.end()
		} else {
			evidence.DiskFull = follow.disks.wasFull(ctx)
		}
	}
	result.DiskFull = evidence.DiskFull
	collected := time.Now()
	result.Outcome, result.Exited = Verdict(evidence), evidence.Exited != nil
	e.metrics.observe(evidence)
	if follow != nil {
		result.startedSeen, result.timedOut = follow.startedSeen, follow.timedOut
		result.Stages.Handoff = between(box.claimed, follow.startedAt)
		result.Stages.Command = between(follow.startedAt, follow.exitedAt)
		result.Stages.Collect = between(follow.exitedSeen, collected)
		logErr = follow.logErr
		result.Load = follow.load
	}
	return result, logErr
}

// secondPreparation is what a second sandbox's preparation may take at least, however little the
// first one left of the preparation's budget.
const secondPreparation = time.Minute

// runsAgain says whether the assignment's first result asks for its second execution: it was
// killed for memory before its time limit, the job names one and the run is not being stopped.
func runsAgain(ctx context.Context, assignment Assignment, first Result) bool {
	return assignment.Again != nil && ctx.Err() == nil && !first.timedOut && first.Outcome.Summary == SummaryKilledForMemory
}

// again runs the assignment's second execution in a sandbox of its own, within what the first left
// of the time limit, and answers its result with the failures of the log's writes. The first
// sandbox goes before the second is made; one that stays keeps the first result. With nothing
// left of the limit the run ends timed out.
func (e *Executor) again(ctx context.Context, assignment Assignment, first Result, writer logFile) (Result, error) {
	if err := first.Release(ctx); err != nil {
		return first, nil //nolint:nilerr // the caller releases it again; the first outcome stands
	}
	second, left := secondTry(assignment, first)
	if !left {
		first.Outcome, first.Outputs, first.Workspace, first.Exited = model.TimedOut(assignment.Timeout), "", "", false
		return first, nil
	}
	_, noted := writer.Write([]byte(assignment.Again.Note))
	result, logErr := e.inSandbox(ctx, second, writer)
	result.Unprepared = nil // the first one's command ran
	return result, errors.Join(noted, logErr)
}

// secondTry is the assignment as its second execution runs it, false where the first one's
// command and what followed it used the whole time limit: from its start to now, its sandbox
// released, whether or not it reported its end.
func secondTry(assignment Assignment, first Result) (Assignment, bool) {
	assignment.budget = assignment.Timeout
	if !first.startedSeen.IsZero() {
		assignment.budget -= time.Since(first.startedSeen)
	}
	if earliest := time.Now().Add(secondPreparation); !assignment.PrepareBy.IsZero() && assignment.PrepareBy.Before(earliest) {
		assignment.PrepareBy = earliest
	}
	// a sandbox of its own (B90): no event of the first reaches it; the image the first ran, so a
	// tag that moved since changes nothing; and the run started once
	assignment.Sandbox, assignment.resolved = uuid.New(), first.Digest
	assignment.Command, assignment.Started = assignment.Again.Command, nil
	return assignment, assignment.budget > 0
}

// freshLog opens the pair's log fresh at the run's path and tells Logged. Each execution's log
// starts empty: a crash, or a leader's settled whose tail the relay still copied, can leave an
// earlier pair's log of the run, and runlog appends to what it finds (B89). The run counts as
// written from before the removal, so no orphan sweep takes the log being opened.
func (e *Executor) freshLog(assignment Assignment) (logFile, error) {
	e.mutex.Lock()
	e.writers[assignment.ID] = nil
	e.mutex.Unlock()
	forget := func() {
		e.mutex.Lock()
		delete(e.writers, assignment.ID)
		e.mutex.Unlock()
	}
	if err := os.Remove(e.options.Logs.Path(assignment.ID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		forget()
		return nil, err
	}
	writer, err := e.options.openLog(assignment.ID)
	if err != nil {
		forget()
		return nil, err
	}
	e.mutex.Lock()
	e.writers[assignment.ID] = writer
	e.mutex.Unlock()
	if e.options.Logged != nil {
		e.options.Logged.Opened(assignment.ID, assignment.Fence)
	}
	return writer, nil
}

// closeLog closes the pair's log durably and answers the length its outcome names. The cut line
// and the last mebibyte go in now (B71), and the log is synced with its path before the caller
// keeps the outcome that names its length: the log is the original, and an outcome only ever names
// a durable prefix of it (B89). Nothing is synced along the way, so a close or a sync that fails
// leaves 0 durable. Logged learns the end.
func (e *Executor) closeLog(assignment Assignment, writer logFile) (int64, error) {
	closeErr := writer.CloseDurably()
	if closeErr == nil {
		closeErr = syncUp(e.options.Logs.Directory(assignment.ID))
	}
	e.mutex.Lock()
	delete(e.writers, assignment.ID)
	e.mutex.Unlock()
	var size int64
	if closeErr == nil {
		size = writer.Size()
	}
	if e.options.Logged != nil {
		e.options.Logged.Ended(assignment.ID, assignment.Fence, size)
	}
	return size, closeErr
}

// prepareFailed is the verdict of a sandbox that could not be prepared: a SummaryError's own
// summary, else the generic one.
func prepareFailed(err error) model.Outcome {
	if summarized, ok := errors.AsType[*SummaryError](err); ok {
		return errored(summarized.Summary)
	}
	return errored("the sandbox could not be prepared: " + err.Error())
}

// sandbox is one prepared sandbox. Its names and its container's id are set while it is
// prepared, before the event stream can route to it, and never change; what its release removed
// is recorded apart, under releasing.
type sandbox struct {
	sandbox   uuid.UUID
	id        string
	directory string
	// network and containerName are recorded before their create: a create whose answer was lost
	// may still have made them, so the release removes them by name (B90); container is the id.
	network       string
	containerName string
	container     string
	image         string // the image's id the container was created from
	laidOut       bool   // its directories exist: Result.Outputs names one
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
		sandbox: id, id: id.String(), directory: filepath.Join(e.options.DataDirectory, "agent", "sandboxes", id.String()), died: make(chan struct{}),
	}
}

func (s *sandbox) end() { s.dieOnce.Do(func() { close(s.died) }) }

// Names of a sandbox's resources carry its id, never reused (B90).
func sandboxName(id uuid.UUID) string { return "builder-sandbox-" + id.String() }

// prepare claims a cold sandbox in B99's order and measures each stage: the image's id looked up,
// the sandbox's directory laid out and its runner listened for, its network created, its
// workspace checked out, its container created and started, the sandbox registered for its
// events.
func (e *Executor) prepare(ctx context.Context, assignment Assignment, stages *Stages) (*sandbox, error) {
	began := time.Now()
	box := e.newSandbox(assignment.Sandbox)
	imageID, err := e.imageOf(ctx, assignment)
	stages.Image = timed(began)
	if errors.Is(err, model.ErrImageMissing) {
		return box, &SummaryError{Summary: model.SummaryImageMissing + assignment.Image, Err: err} // as M1 names it
	}
	if err != nil {
		return box, failedAt(model.PreparationImage, fmt.Errorf("look the image up: %w", err))
	}
	box.image = imageID
	if assignment.Digest != "" && imageID != assignment.Digest {
		return box, &SummaryError{Summary: "the image moved: " + assignment.Image + " is " + imageID + ", not " + assignment.Digest, Err: errStale}
	}
	// The sandbox uses its image's caches from here until its container is gone: the sweep leaves
	// them alone, and one it is removing is waited for and made afresh (B70).
	if err := e.cacheUses.Acquire(ctx, assignment.Sandbox, imagecache.Key(assignment.Project, model.ImageCacheName(imageID))); err != nil {
		return box, failedAt(model.PreparationCache, fmt.Errorf("wait for the removal of the image's caches: %w", err))
	}
	if err := e.layOut(box, assignment); err != nil {
		return box, err // layOut says at which step
	}
	box.laidOut = true
	labels := e.labels(assignment)
	box.network = sandboxName(assignment.Sandbox)
	stage := time.Now()
	if err := e.options.Runtime.CreateNetwork(ctx, box.network, labels); err != nil {
		return box, failedAt(model.PreparationNetwork, err)
	}
	stages.Network = timed(stage)
	stage = time.Now()
	if err := e.options.Checkout(ctx, assignment, filepath.Join(box.directory, workspaceDirectory)); err != nil {
		return box, checkoutFailed(err)
	}
	stages.Checkout = timed(stage)
	copied, err := placeInputs(filepath.Join(box.directory, inputsDirectory), assignment.Inputs)
	if copied > 0 && e.options.Emitter != nil { // a host that cannot link copies every input again
		wideevent.Begin(e.options.Emitter, "execute.inputs").Int64("execute.inputs_copied", int64(copied)).
			Int64("execute.inputs", int64(len(assignment.Inputs))).Success().Emit()
	}
	if errors.Is(err, ErrInputChanged) {
		// "the input is not the file its hash names: <name>"
		return box, failedAt(model.PreparationChangedInput, &SummaryError{Summary: err.Error(), Err: err})
	}
	if err != nil {
		return box, failedAt(model.PreparationInputs, fmt.Errorf("place the job's inputs: %w", err))
	}
	if err := e.startContainer(ctx, box, assignment.ID, e.spec(assignment, box, labels), stages); err != nil {
		if errors.Is(err, containers.ErrImageHome) {
			return box, err // the image's fault on every host, as a missing one: no step
		}
		return box, failedAt(model.PreparationContainer, err)
	}
	box.claimed = time.Now()
	stages.Claim = between(began, box.claimed)
	return box, nil
}

// imageOf is the id of the image the assignment runs: the runtime's for its reference, or the one
// a first execution ran.
func (e *Executor) imageOf(ctx context.Context, assignment Assignment) (string, error) {
	if assignment.resolved != "" {
		return assignment.resolved, nil
	}
	return e.options.Runtime.Digest(ctx, assignment.Image)
}

// layDirectories makes every directory of the sandbox's own that a sandbox mounts, before any
// create: a mounted directory that is missing the kubelet makes itself, as root's, and the agent
// cannot remove that again (B178).
func (s *sandbox) layDirectories() error {
	for _, directory := range []string{"socket", workspaceDirectory, inputsDirectory, outputsDirectory, homeDirectory} {
		if err := os.MkdirAll(filepath.Join(s.directory, directory), 0o755); err != nil { //nolint:gosec // G301: the sandbox's user reads them
			return err
		}
	}
	return nil
}

// layOut makes the sandbox's directories and M1's cache directories and listens for its runner.
func (e *Executor) layOut(box *sandbox, assignment Assignment) error {
	if err := box.layDirectories(); err != nil {
		return failedAt(model.PreparationDirectory, err)
	}
	session, err := Listen(filepath.Join(box.directory, "socket", "agent.sock"))
	if err != nil {
		return failedAt(model.PreparationDirectory, err)
	}
	box.session = session
	for _, cache := range model.SandboxCaches { // the sandbox's user writes them, as M1's (B70)
		if err := os.MkdirAll(e.cacheDirectory(assignment.Project, box.image, cache), 0o750); err != nil {
			return failedAt(model.PreparationCache, fmt.Errorf("the cache %s: %w", cache.Name, err))
		}
	}
	e.markDownloads(assignment.Project)
	used, imageCaches := time.Now(), model.ImageCaches(e.cachesDirectory(), assignment.Project, box.image)
	if err := os.Chtimes(imageCaches, used, used); err != nil { // the use a later sweep reads (B70)
		return failedAt(model.PreparationCache, fmt.Errorf("mark the use of the image's caches %s: %w (the agent's user must own that directory: "+
			"give it back to that user, or remove it, which starts the image's caches afresh)", imageCaches, err))
	}
	return nil
}

// startContainer creates the sandbox's container under its name, registers it for its events
// before the start (a die right after it must find its sandbox) and starts it; the registration
// is the stage `events`, the rest `container`.
func (e *Executor) startContainer(ctx context.Context, box *sandbox, assignment uuid.UUID, spec containers.ContainerSpec, stages *Stages) error {
	box.containerName = spec.Name
	stage := time.Now()
	id, err := e.options.Runtime.CreateContainer(ctx, spec)
	if err != nil {
		return err
	}
	box.container = id
	created := time.Since(stage)
	stage = time.Now()
	e.track(box)
	stages.Events = timed(stage)
	stage = time.Now()
	err = e.options.Runtime.StartContainer(ctx, id)
	started := time.Since(stage)
	e.saySlowStart(box, assignment, started, err)
	if errors.Is(err, containers.ErrImageHome) {
		return &SummaryError{Summary: fmt.Sprintf("the image's home is over %d GiB or %d entries, or nests over %d directories deep: "+
			"more than a sandbox copies", homecopy.MaximumBytes>>30, homecopy.MaximumEntries, homecopy.MaximumDepth), Err: err}
	}
	if err = cmp.Or(err, ctx.Err()); err != nil { // a start that came too late is a failed preparation too
		return err
	}
	stages.Container = new(created + started)
	return nil
}

// saySlowStart says a container start that took longer than slowStart, however it ended.
func (e *Executor) saySlowStart(box *sandbox, assignment uuid.UUID, took time.Duration, err error) {
	if e.options.Emitter == nil || took <= e.options.slowStart {
		return
	}
	we := wideevent.Begin(e.options.Emitter, "execute.slow_start")
	defer we.Emit()
	we.UUID("assignment.id", assignment).String("sandbox.id", box.id).Float64("container.start_seconds", took.Seconds())
	if err != nil {
		we.Failure(err)
		return
	}
	we.Success()
}

// track routes the container's die and oom events to its sandbox.
func (e *Executor) track(box *sandbox) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.boxes[box.container] = box
}

// labels are a sandbox's container's and network's (B90): the agent's event stream and its listing
// find them by builder.agent.
func (e *Executor) labels(assignment Assignment) map[string]string {
	labels := maps.Clone(e.options.Labels)
	if labels == nil {
		labels = map[string]string{}
	}
	labels["builder.sandbox"], labels[containers.AgentLabel], labels["builder.project"] = assignment.Sandbox.String(), e.options.Instance, assignment.Project.String()
	return labels
}

// spec is the sandbox's container (B90): the runner as PID 1, the fixed environment, the mounts
// below the data directory, the limits, no capability, no new privileges, no health check.
func (e *Executor) spec(assignment Assignment, box *sandbox, labels map[string]string) containers.ContainerSpec {
	mounts := []containers.Mount{
		{Source: filepath.Join(box.directory, workspaceDirectory), Target: "/workspace"},
		{Source: filepath.Join(box.directory, "socket"), Target: "/run/builder", ReadOnly: true},
		{Source: e.options.RunnerBinary, Target: "/opt/builder/builder", ReadOnly: true},
		{Source: filepath.Join(box.directory, inputsDirectory), Target: "/opt/builder/inputs", ReadOnly: true}, // B123, every sandbox
		{Source: filepath.Join(box.directory, outputsDirectory), Target: "/opt/builder/outputs"},
	}
	for _, cache := range model.SandboxCaches { // M1's directories, as M1 mounts them (B90, B70)
		mounts = append(mounts, containers.Mount{Source: e.cacheDirectory(assignment.Project, box.image, cache), Target: "/cache/" + cache.Name})
	}
	environment := model.SandboxEnvironment() // the agent's runs' policy names it (model.AgentSandboxPolicy, B74)
	return containers.ContainerSpec{
		Name: sandboxName(assignment.Sandbox), Image: box.image, Reference: assignment.Image, Labels: labels, User: model.AgentSandboxUser,
		Entrypoint: model.AgentSandboxEntrypoint(), Mounts: mounts, Network: box.network, Env: environment,
		CPUs: assignment.Limits.CPUs, Memory: assignment.Limits.Memory, Processes: assignment.Limits.Processes,
		Tmpfs: assignment.Limits.Tmpfs, Home: containers.Mount{Source: filepath.Join(box.directory, homeDirectory), Target: model.SandboxHome},
	}
}

// cachesDirectory holds the projects' caches below the data directory.
func (e *Executor) cachesDirectory() string { return filepath.Join(e.options.DataDirectory, "cache") }

// cacheDirectory is a project's directory of one cache for a sandbox of the image digest, laid out
// as the server's executor lays out its own (B70, B90): the caches of what the image's tools made
// are the image's, the downloads the project's.
func (e *Executor) cacheDirectory(project uuid.UUID, digest string, cache model.Cache) string {
	return model.CacheDirectory(e.cachesDirectory(), project, digest, cache)
}

// release lets the runner go, ends its session and removes the sandbox, retried (Result.Release).
// The removals run on a context the caller's end does not cut (B86: the stopping agent removes);
// the caller's end only ends the wait between attempts.
func (e *Executor) release(ctx context.Context, box *sandbox) error {
	box.releasing.Lock()
	defer box.releasing.Unlock()
	removing := e.options.Shutdown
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
			case <-removing.Done():
				backoff.Stop()
				return err // the agent shuts down: the next start's RemoveLeftovers takes what is left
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
	e.cacheUses.Release(box.sandbox) // no container mounts its image's caches any more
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
func (e *Executor) supervise(ctx context.Context, box *sandbox, assignment Assignment, writer logFile) (Evidence, *following) {
	if _, err := box.session.Accept(ctx, time.Now().Add(connectTimeout)); err != nil {
		return e.ended(ctx, box), nil
	}
	follow := &following{executor: e, box: box, assignment: assignment, writer: writer}
	// the handoff: what the cgroup counted and who was there before the job (B133)
	follow.baseline = e.options.Evidence.Baseline(box.container)
	follow.neighbours = e.neighbours.watch()
	defer follow.neighbours()        // a command without `exited` ends its watch here
	follow.disks = e.watchDisks(ctx) // the caller's to end (inSandbox)
	if err := box.session.Send(protocol.Job{Command: assignment.Command, Environment: assignment.Environment, Directory: assignment.Directory}, time.Now().Add(sendTimeout)); err != nil {
		follow.disks.end()
		return e.ended(ctx, box), nil
	}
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
	writer     logFile
	startedAt  time.Time // the runner's `started.at`
	exitedAt   time.Time // the runner's `exited.at`
	exitedSeen time.Time // when `exited` reached the agent
	// startedSeen is when `started` reached the agent: the time limit counts from there
	startedSeen time.Time
	timedOut    bool
	logErr      error // the first failed write of the log; nothing more is written then
	baseline    cgroup.Counters
	neighbours  func() (most int) // ends the watch and answers it
	load        *model.Load       // measured at `exited`
	disks       *diskWatch        // the looks at the volumes, from the job on (B179)
}

// exited takes the runner's `exited`: the load is read first, while the cgroup is there, then
// the evidence of the command's end (B88, B133).
func (f *following) exited(ctx context.Context, exited protocol.Exited) Evidence {
	f.exitedAt, f.exitedSeen = exited.At, time.Now()
	neighbours := int64(f.neighbours()) // the command ended: who comes during the reads is no neighbour of it
	load, limits := loadOf(f.executor.options.Evidence.Load(f.box.container, f.baseline, exited.Evidence)), f.assignment.Limits
	load.CPULimit, load.MemoryLimitBytes, load.Neighbours = &limits.CPUs, &limits.Memory, &neighbours
	f.load = &load
	evidence := f.executor.collect(ctx, f.box, exited)
	evidence.TimedOut, evidence.Timeout = f.timedOut, f.assignment.Timeout
	return evidence
}

// started records the runner's acknowledgement of exec and tells the assignment's caller.
func (f *following) started(acknowledged time.Time) {
	f.startedAt, f.startedSeen = acknowledged, time.Now()
	if f.assignment.Started != nil {
		f.assignment.Started(acknowledged)
	}
}

// output hands the command's output to the assignment's Output, if any, and writes what it answers
// into the run's log (B89).
func (f *following) output(data protocol.Output) {
	if f.assignment.Output != nil {
		data = f.assignment.Output(data)
	}
	if f.logErr != nil {
		return
	}
	if _, err := f.writer.Write(data); err != nil {
		f.logErr = err
	}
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
				f.started(typed.At)
				timer := time.NewTimer(cmp.Or(f.assignment.budget, f.assignment.Timeout))
				defer timer.Stop()
				timeout = timer.C
			case protocol.Failed:
				return Evidence{Failed: &typed.Reason}
			case protocol.Output:
				f.output(typed)
			case protocol.Exited:
				return f.exited(ctx, typed)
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
			if f.executor.options.diedTaken != nil {
				f.executor.options.diedTaken()
			}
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
		return follow.exited(ctx, typed), true
	case protocol.Started:
		follow.started(typed.At)
	case protocol.Failed:
		return Evidence{Failed: &typed.Reason}, true
	case protocol.Output:
		follow.output(typed)
	}
	return Evidence{}, false
}

// drained reads what the runner sent before its connection ended: an `exited` already in the
// queue still counts (B88's order), else the runner ended. Its connection can end before the
// runtime knows how its container did, so the runtime's word on memory is asked for once it told
// that end, or drainBound passed: a kill that took the runner too is known only then.
func (e *Executor) drained(ctx context.Context, follow *following) Evidence {
	for {
		select {
		case message := <-follow.box.session.Messages():
			if evidence, done := e.take(ctx, follow, message); done {
				return evidence
			}
		default:
			select {
			case <-follow.box.died:
			case <-time.After(drainBound):
			case <-ctx.Done():
				return Evidence{Stopped: true}
			}
			return e.ended(ctx, follow.box)
		}
	}
}

// collect takes the evidence after `exited` in B88's order: the cgroup's processes and its
// oom_kill counter, read now or as the runner reported them (B148), then the probe; one entry and an echo within echoTimeout is the fast path,
// anything else the slow one.
func (e *Executor) collect(ctx context.Context, box *sandbox, exited protocol.Exited) Evidence {
	evidence := Evidence{Exited: &Exited{Status: exited.Status}}
	processes, processesErr := e.options.Evidence.Processes(box.container, exited.Evidence)
	kills, killsErr := e.options.Evidence.OOMKills(box.container, exited.Evidence)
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

// terminate ends a stopped execution's sandbox before anything of its log is written or synced
// (B85): the runner's connection closes at once, then the container is killed and its end
// confirmed by the runtime, again with backoff while a kill or the runtime fails, each failure
// said on a wide event, until it is confirmed or the agent shuts down. The execution, and with it
// its slot, lasts until then (B84).
func (e *Executor) terminate(box *sandbox) {
	if box.session != nil {
		_ = box.session.Close() // the job loses its runner at once; the release closes it again
	}
	if box.container == "" {
		return
	}
	wait := killBackoffFirst
	for attempt := 1; ; attempt++ {
		err := e.killConfirmed(box)
		if err == nil {
			return
		}
		if e.options.Emitter != nil {
			we := wideevent.Begin(e.options.Emitter, "execute.kill")
			we.String("sandbox.id", box.id).Int("execute.kill.attempt", attempt).Bool("degraded", true).Failure(err)
			we.Emit()
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-e.options.Shutdown.Done():
			timer.Stop()
			return // the next start's RemoveLeftovers takes the container (B86)
		}
		wait = min(2*wait, killBackoffCap)
	}
}

// killConfirmed kills the box's container and asks the runtime whether it still runs, each call
// bounded by killBound on the agent's shutdown context.
func (e *Executor) killConfirmed(box *sandbox) error {
	killing, cancel := context.WithTimeout(e.options.Shutdown, killBound)
	defer cancel()
	killErr := e.options.Runtime.KillContainer(killing, box.container)
	state, err := e.options.Runtime.InspectContainer(killing, box.container)
	switch {
	case errors.Is(err, containers.ErrNotFound):
		return nil // gone: removed behind the agent's back
	case err != nil:
		return errors.Join(killErr, fmt.Errorf("inspect the killed container: %w", err))
	case state.Running:
		return errors.Join(killErr, errors.New("the container still runs after its kill"))
	}
	return nil
}

// slowPath kills the container, waits for its end and adds the runtime's word on memory (B88):
// the counter read before the kill stays decisive above 0.
func (e *Executor) slowPath(ctx context.Context, box *sandbox, evidence Evidence) Evidence {
	evidence.SlowPath = true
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
