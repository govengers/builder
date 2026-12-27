package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/workspace"
)

// Executions executes the agent's assignments on its runtime (W8f): the state machine's
// Executor, the log it has of each executing run (B86's hello), the removal of what an earlier
// process left (B86), and the runtime's events of its containers (B88).
type Executions interface {
	runs.Executor
	LogBytes(pair runs.Pair) int64
	RemoveLeftovers(ctx context.Context) error
	RemoveOrphanLogs(held func(run uuid.UUID) bool) error
	Background(ctx context.Context) error
	UnpinStale(ctx context.Context, held func(pair runs.Pair) bool) (malformed []string, err error)
	Prove(ctx context.Context) error
	// UseCaches, RemoveSetAsideCaches and SaveCaches keep or drop the caches an earlier process
	// left (B177).
	UseCaches(ctx context.Context) (execute.CachesStart, error)
	RemoveSetAsideCaches(ctx context.Context) error
	SaveCaches(ctx context.Context) error
	ContainerDied(containerID string)
	ContainerOOM(containerID string)
	Resync(ctx context.Context)
	// RemoveInterrupted and Unused are what a full disk's cleanup takes (roomKeeper).
	unusedSpace
	// Settled ends what the agent keeps of a pair past its execution: a build's binaries, once the
	// build is settled after every unit of its run (B120).
	Settled(pair runs.Pair)
}

// ExecutionsOf adapts W8f's executor to Executions: each assignment's objects are fetched into the
// agent's store first (stage `fetch`, B80, B92, B99), pinned by the pair (pairPin) until the execution
// ended; then it runs in a sandbox of its own id (never reused, B90) under the agent's limits, with
// the job's environment of B87. The workspace's checkout reads the store itself: the execution,
// and with it the checkout, starts only once the run's fetch succeeded. The start check (B88, B156)
// proves a sandbox of the runtime with probeImage, the agent's own image, by the id the runtime
// answers for it (B74).
func ExecutionsOf(options ExecutionsOptions) Executions {
	unpins := options.Unpins
	if unpins == nil {
		unpins = NewUnpinner(options.Objects, nil)
	}
	limits := options.Limits
	return &executions{
		executor: options.Executor, runtime: options.Runtime, objects: options.Objects, unpins: unpins,
		limits:  execute.Limits{CPUs: limits.CPUs, Memory: limits.Memory, Processes: int64(limits.Processes), Tmpfs: options.TmpfsBytes},
		emitter: options.Emitter, probeImage: options.ProbeImage, sweepInterval: cmp.Or(options.SweepInterval, execute.CacheSweepInterval),
		boundInterval:       cmp.Or(options.BoundInterval, execute.CacheBoundInterval),
		unremovableInterval: cmp.Or(options.UnremovableInterval, unremovableInterval),
		binaries:            options.Binaries, files: options.Files, link: os.Link,
		architecture: options.Architecture, buildOutputsBytes: cmp.Or(options.BuildOutputsBytes, DefaultBuildOutputsBytes),
	}
}

// ExecutionsOptions are ExecutionsOf's dependencies: W8f's executor, the runtime's client, the
// agent's object store, the unpinner that removes the runs' pins in the background (one of its own
// when nil; the checkout's UnpinningCheckout queues on the same one), the sandboxes' limits and
// the agent's own image for B88's probe.
type ExecutionsOptions struct {
	Executor *execute.Executor
	Runtime  execute.Runtime
	Objects  hostshare.Objects
	Unpins   *Unpinner
	// Binaries are the units' test binaries, which a unit run's build and units need (B143).
	Binaries *hostshare.Binaries
	// Files moves a split run's files between agents (B140, B144); without it an assignment that
	// has such files is errored.
	Files  hostshare.Files
	Limits protocol.Limits
	// TmpfsBytes is every sandbox's tmpfs at /tmp, 0 for none (B90); it fits Limits.Memory.
	TmpfsBytes int64
	ProbeImage string
	// Emitter takes each execution's event, agent.execution, on which everything its fetch, its
	// checkout and its sandbox say lands; nil discards them.
	Emitter wideevent.Emitter
	// SweepInterval is how often Background sweeps the caches, execute.CacheSweepInterval when 0;
	// BoundInterval how often it bounds their size, execute.CacheBoundInterval when 0.
	SweepInterval time.Duration
	BoundInterval time.Duration
	// UnremovableInterval is how often Background tries the sandbox directories that could not be
	// removed again (B86), every 10 minutes when 0.
	UnremovableInterval time.Duration
	// Architecture is the agent's own (its hello's): a unit run's build or unit that names another
	// GOARCH is refused (B120, B130).
	Architecture protocol.Architecture
	// BuildOutputsBytes bounds the outputs the agent copies of a build (UNIT_OUTPUTS_MAXIMUM_GIBIBYTES,
	// B123), DefaultBuildOutputsBytes when 0.
	BuildOutputsBytes int64
}

// DefaultBuildOutputsBytes is UNIT_OUTPUTS_MAXIMUM_GIBIBYTES' default, 4 GiB (B123).
const DefaultBuildOutputsBytes = 4 << 30

type executions struct {
	executor            *execute.Executor
	runtime             execute.Runtime
	objects             hostshare.Objects
	unpins              *Unpinner
	limits              execute.Limits
	probeImage          string
	emitter             wideevent.Emitter
	sweepInterval       time.Duration
	boundInterval       time.Duration
	unremovableInterval time.Duration
	architecture        protocol.Architecture
	binaries            *hostshare.Binaries
	files               hostshare.Files
	// link is os.Link, a test's seam for a filesystem that does not link.
	link func(source, destination string) error
	// buildOutputsBytes bounds a build's outputs (B123).
	buildOutputsBytes int64
}

// RemoveInterrupted removes the caches and object stores an interrupted removal left moved aside.
func (e *executions) RemoveInterrupted(ctx context.Context) error {
	return errors.Join(e.executor.RemoveLeftCaches(ctx), e.objects.RemoveReplaced(ctx))
}

// Unused lists the entries of caches and the downloads unused for an hour, or, whole, all caches,
// object stores and test binaries nothing uses now.
func (e *executions) Unused(ctx context.Context, whole bool) (execute.Unused, error) {
	if !whole {
		return e.executor.UnusedEntries(ctx, time.Now())
	}
	unused, err := e.executor.UnusedCaches()
	if err != nil {
		unused.Unreadable = append(unused.Unreadable, err) // the stores go all the same
	}
	stores, err := e.objects.Idle()
	if err != nil {
		unused.Unreadable = append(unused.Unreadable, err)
	}
	for _, store := range stores {
		unused.Removables = append(unused.Removables, store)
	}
	if e.binaries != nil {
		for _, binary := range e.binaries.Idle() {
			unused.Removables = append(unused.Removables, binary)
		}
	}
	return unused, nil
}

// Settled removes a build's binaries once it is settled (B120); what a failed removal leaves goes at
// the next start (RemoveOrphanLogs).
func (e *executions) Settled(pair runs.Pair) { _ = e.executor.RemoveBuild(pair.Assignment) }

// Background removes the runs' pins, sweeps the caches of images the sandboxes left and bounds the
// size of every project's image caches (B70, B90) until ctx, the agent's shutdown, ends.
func (e *executions) Background(ctx context.Context) error {
	var caching sync.WaitGroup
	var swept, bounded error
	caching.Go(func() { swept = e.executor.SweepCachesEvery(ctx, e.sweepInterval) })
	caching.Go(func() { bounded = e.executor.BoundCachesEvery(ctx, e.boundInterval) })
	caching.Go(func() { e.executor.RemoveUnremovableEvery(ctx, e.unremovableInterval) })
	unpinned := e.unpins.Run(ctx)
	caching.Wait()
	return errors.Join(unpinned, swept, bounded)
}

func (e *executions) UseCaches(ctx context.Context) (execute.CachesStart, error) {
	return e.executor.UseCaches(ctx)
}

func (e *executions) RemoveSetAsideCaches(ctx context.Context) error {
	return e.executor.RemoveLeftCaches(ctx)
}

func (e *executions) SaveCaches(ctx context.Context) error { return e.executor.SaveCaches(ctx) }

func (e *executions) Prove(ctx context.Context) error {
	id, err := e.runtime.Digest(ctx, e.probeImage)
	if err != nil {
		return fmt.Errorf("look the agent's image %s up: %w", e.probeImage, err)
	}
	return e.executor.Prove(ctx, e.probeImage, id, e.limits)
}

// unremovableInterval is the UnremovableInterval of an agent.
const unremovableInterval = 10 * time.Minute

// The budget before a run's command (B85, B92, B117 (6)): its fetch and its sandbox's preparation
// share preparationBudget, the 15 minutes of preparation B85's backstop allows before the
// command; the fetch waits for the server's hold within it, again with backoff while the server's
// repository lacks the commit or the server cannot serve it (B134), and the preparation gets what
// the fetch left.
const (
	fetchBackoffFirst = 500 * time.Millisecond
	fetchBackoffCap   = 10 * time.Second
	preparationBudget = 15 * time.Minute
)

func (e *executions) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	we := wideevent.Begin(e.emitter, "agent.execution")
	defer func() {
		clipFields(we)
		we.Emit()
	}()
	we.UUID("assignment.id", assign.Assignment).Int64("assignment.fence", assign.Fence).UUID("project.id", assign.Project)
	execution := e.execute(wideevent.NewContext(ctx, we), assign, started)
	conclude(we, ctx.Err() != nil, execution)
	return execution
}

// conclude says on the execution's event how it ended. Only an errored execution nobody asked to
// end is a failure: a cancelled, superseded or fenced run ends errored too, and a moved image is
// assigned again.
func conclude(we *wideevent.Event, endedByCaller bool, execution runs.Execution) {
	we.String("execution.verdict", execution.Outcome.Verdict)
	switch {
	case endedByCaller:
		we.Bool("execution.ended_by_caller", true).Success()
	case execution.Stale != nil:
		we.Bool("execution.stale", true).Success()
	case execution.Outcome.Verdict == string(model.VerdictErrored):
		we.Failure(errors.New(execution.Outcome.Summary))
	default:
		we.Success()
	}
}

// executionFieldLimit bounds each text of an execution's event: git's standard error alone may be
// a mebibyte, and the line goes to the host's disk.
const executionFieldLimit = 4 << 10

// clipFields cuts every text of the event at executionFieldLimit.
func clipFields(we *wideevent.Event) {
	for _, field := range we.Fields() {
		if text, ok := field.Value.(string); ok && len(text) > executionFieldLimit {
			we.String(field.Key, strings.ToValidUTF8(text[:executionFieldLimit], ""))
		}
	}
}

// execute is Execute under the execution's event.
func (e *executions) execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	pin := pairPin(runs.Pair{Assignment: assign.Assignment, Fence: assign.Fence})
	unpin := func() { e.unpins.Unpin(assign.Project, pin) } // at once: only removals wait in the background
	began := time.Now()
	budget := began.Add(preparationBudget)
	err := e.fetch(ctx, budget, assign.Project, pin, assign.Commit)
	if err != nil {
		wideevent.FromContext(ctx).Err("fetch.error", err) // the summary names only the kind of it
		fetched := time.Since(began)
		return runs.Execution{
			Outcome:    protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: fetchSummary(err)},
			Stages:     execute.Stages{Fetch: &fetched}.JSON(),
			Unprepared: unfetched(ctx, err),
			Release:    func(context.Context) (runs.Release, error) { unpin(); return runs.Release{}, nil }, // a partial fetch's pin
		}
	}
	bounded, cancel := context.WithDeadline(ctx, budget) // a unit's binary comes within it too
	job, refused := e.jobOf(bounded, assign)
	cancel()
	fetched := time.Since(began)
	if refused != nil {
		return runs.Execution{
			Outcome: *refused, Stages: execute.Stages{Fetch: &fetched}.JSON(), Unprepared: job.unprepared,
			Release: func(context.Context) (runs.Release, error) { unpin(); return runs.Release{}, nil },
		}
	}
	sandbox := uuid.New()
	result := e.executor.Execute(ctx, execute.Assignment{
		ID: assign.Assignment, Fence: assign.Fence, Project: assign.Project, Sandbox: sandbox, Commit: assign.Commit, Tree: assign.Tree,
		Image: assign.Image, Digest: manifestDigest(assign), Inputs: job.inputs, Command: job.command, Timeout: job.timeout,
		Environment: job.environment, Directory: job.directory, Limits: e.limits, Started: started, PrepareBy: budget, Output: job.output,
		Again: job.again,
	})
	result.Stages.Fetch = &fetched
	outcome := protocol.OutcomeOf(job.judged(result))
	results, failed := resultsOf(ctx, assignedAt(began, assign), job, &result) // after `exited`, before the release (B123)
	if failed != nil {
		outcome, results = *failed, nil
	}
	return runs.Execution{
		Stale:      staleOf(assign, result),
		Unprepared: result.Unprepared,
		Prepared:   result.Stages.Claim != nil,
		Outcome:    outcome, Digest: result.Digest, LogBytes: result.LogBytes, Stages: result.Stages.JSON(), Load: result.LoadJSON(), UnitResults: results,
		Release: func(ctx context.Context) (runs.Release, error) {
			if err := result.Release(ctx); err != nil {
				return runs.Release{}, err
			}
			job.done()
			unpin() // unless the checkout's success queued it: a failed checkout's pin, once the sandbox is gone; the slot does not wait for it
			return runs.Release{Sandbox: result.Sandbox.String()}, nil
		},
	}
}

// resultsGrace is B85's backstop after the command: what a job's results have past its budget and
// its timeout.
const resultsGrace = 5 * time.Minute

// assignedAt is when the leader's record gave the assignment to this agent, from which the
// leader counts: a welcome's assign is older than the execution it begins.
func assignedAt(began time.Time, assign protocol.Assign) time.Time {
	return began.Add(-time.Duration(assign.AssignedSeconds) * time.Second)
}

// resultsOf takes the job's results by the time the leader would end the run: an upload the server
// goes on refusing for now ends then, while a paused leader ends nothing.
func resultsOf(ctx context.Context, assigned time.Time, made job, result *execute.Result) (json.RawMessage, *protocol.Outcome) {
	bounded, cancel := context.WithDeadline(ctx, assigned.Add(preparationBudget+made.timeout+resultsGrace))
	defer cancel()
	return made.results(bounded, result)
}

// staleOf is the digests an executor's refusal read for the assignment's images (B83), nil when it
// ran: the leader assigns it again with them. An id stale cannot carry leaves the run errored
// "the image moved".
func staleOf(assign protocol.Assign, result execute.Result) map[string]string {
	if !result.Stale || !protocol.IsImageDigest(result.Digest) {
		return nil
	}
	return map[string]string{assign.Image: result.Digest}
}

// manifestDigest is the digest the assignment's manifest binds its image to (B83), empty when it
// names none: the runtime's current one then.
func manifestDigest(assign protocol.Assign) string {
	for _, image := range assign.Manifest {
		if image.Reference == assign.Image {
			return image.Digest
		}
	}
	return ""
}

// jobEnvironment is what a command's job frame adds to the sandbox's environment (B87, B90): the
// run's id and the assignment's, equal for an M3 run (B130), and a shard's variables (B135); a
// build's and a unit's frame is model.UnitJobVariables.
func jobEnvironment(assign protocol.Assign) []string {
	variables := []string{model.RunIDVariable + "=" + assign.Assignment.String(), model.AssignmentIDVariable + "=" + assign.Assignment.String()}
	if assign.Shard != nil {
		variables = append(variables, assign.Shard.Variables()...)
	}
	return variables
}

// fetch copies the commit's objects into the store under pin by budget.
func (e *executions) fetch(ctx context.Context, budget time.Time, project uuid.UUID, pin, commit string) error {
	bounded, cancel := context.WithDeadline(ctx, budget)
	defer cancel()
	return untilPassed(bounded, func() error {
		_, err := e.objects.Fetch(bounded, project, pin, commit)
		return err
	})
}

// untilPassed runs try, again with backoff while its failure is one that passes (retriedFetch), no
// sooner than the server asked for, however long, until ctx ends; any other ends it.
func untilPassed(ctx context.Context, try func() error) error {
	wait := fetchBackoffFirst
	for {
		err := try()
		if !retriedFetch(err) {
			return err
		}
		timer := time.NewTimer(max(wait, hostshare.RetryAfter(err)))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(err, ctx.Err())
		}
		wait = min(2*wait, fetchBackoffCap)
	}
}

// unfetched is what a fetch's failure says of the host: the step `fetch` where it failed there, nil
// where the server or the repository failed it, or the execution was stopped.
func unfetched(ctx context.Context, err error) *model.Unprepared {
	if ctx.Err() != nil || !hostshare.OfTheHost(err) {
		return nil
	}
	return &model.Unprepared{Stage: model.PreparationFetch, Timeout: errors.Is(err, hostshare.ErrTimedOut) || errors.Is(err, context.DeadlineExceeded)}
}

// retriedFetch says whether a later try may succeed: the commit not there yet (B117, unless the
// source says it never will be), or a server that could not serve the fetch now (B134). A hold of the server's repositories by path that ran
// out (ErrHeld alone) has used the budget up.
func retriedFetch(err error) bool {
	if errors.Is(err, hostshare.ErrCommitMissing) {
		return !errors.Is(err, hostshare.ErrCommitFinal)
	}
	return errors.Is(err, hostshare.ErrUnavailable)
}

// fetchSummary is the verdict of a run whose objects could not be fetched: its cause named, never a
// path of the agent's host.
func fetchSummary(err error) string {
	switch {
	case errors.Is(err, hostshare.ErrHeld) && errors.Is(err, hostshare.ErrUnavailable):
		// a 503: a standby, a pause, a proxy or a collection, the agent cannot tell which
		return "the run's objects could not be fetched: the server could not serve them (unavailable, or the repository under maintenance)"
	case errors.Is(err, hostshare.ErrHeld):
		return "the run's objects could not be fetched: the project's repository was under maintenance"
	case errors.Is(err, hostshare.ErrCommitMissing):
		return "the run's objects could not be fetched: the project's repository lacks the commit"
	case errors.Is(err, hostshare.ErrNoRepository):
		return "the run's objects could not be fetched: the server has no repository of the project"
	case errors.Is(err, hostshare.ErrUnavailable) && !errors.Is(err, context.Canceled):
		return "the run's objects could not be fetched: the server could not be reached"
	case errors.Is(err, hostshare.ErrTimedOut), errors.Is(err, context.DeadlineExceeded):
		return "the run's objects could not be fetched: the fetch ran out of its time"
	case errors.Is(err, context.Canceled):
		return "the run's objects could not be fetched: the run was stopped"
	default:
		return "the run's objects could not be fetched"
	}
}

// RepairingCheckout is checkout, and once more into the emptied workspace when it failed: the
// objects are then fetched into a new store (B146). The tree's own fault is not the store's, nor is
// a checkout refused before it read any.
func RepairingCheckout(objects hostshare.Objects, checkout execute.Checkout) execute.Checkout {
	return func(ctx context.Context, assignment execute.Assignment, directory string) error {
		failed := checkout(ctx, assignment, directory)
		var refused *execute.SummaryError
		if failed == nil || ctx.Err() != nil || errors.Is(failed, workspace.ErrTree) || errors.As(failed, &refused) && refused.Unread {
			return failed
		}
		if err := untilPassed(ctx, func() error { return objects.Repair(ctx, assignment.Project, assignment.Pin(), assignment.Commit) }); err != nil {
			wideevent.FromContext(ctx).Err("store.repair_error", err)
			return failed
		}
		if err := emptyWorkspace(directory); err != nil {
			return errors.Join(failed, err)
		}
		return checkout(ctx, assignment, directory)
	}
}

// emptyWorkspace removes what a failed checkout left in the workspace and keeps the directory.
func emptyWorkspace(directory string) error {
	root, err := os.OpenRoot(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	entries, err := os.ReadDir(directory)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := root.RemoveAll(entry.Name()); err != nil {
			return err
		}
	}
	return nil
}

// UnpinningCheckout is checkout followed, once it succeeded, by the unpin of the run's objects,
// through unpins: the workspace holds the tree then (B92), and the launch waits for no removal. An
// assignment that may run a second time keeps them: its release unpins.
func UnpinningCheckout(unpins *Unpinner, checkout execute.Checkout) execute.Checkout {
	return func(ctx context.Context, assignment execute.Assignment, workspace string) error {
		if err := checkout(ctx, assignment, workspace); err != nil {
			return err
		}
		if assignment.Again == nil {
			unpins.Unpin(assignment.Project, assignment.Pin())
		}
		return nil
	}
}

func (e *executions) LogBytes(pair runs.Pair) int64 { return e.executor.LogBytes(pair.Assignment) }

// pairPin is the pin of a pair's objects (B92): its assignment's id and its fence, so a pair's unpin
// still queued never takes the pin of the assignment's next fence (an M3 assignment's id is its
// run's, which a reassignment keeps).
func pairPin(pair runs.Pair) string {
	return execute.Assignment{ID: pair.Assignment, Fence: pair.Fence}.Pin()
}

// pinKind is what a pin in the agent's object store names.
type pinKind int

const (
	pinOther     pinKind = iota // none of the runs path's: kept
	pinOfPair                   // a pair's, pairPin
	pinBare                     // a bare id: a version-1 agent's pin of a run (B130) or a sandbox's of an earlier process
	pinMalformed                // an id with a suffix that is no fence: kept, and said
)

// pinnedPair reads a pin: the pair pairPin named, or what else it is. The fence is the suffix after
// the last '-' (a UUID has dashes of its own), a positive number in pairPin's spelling.
func pinnedPair(pin string) (runs.Pair, pinKind) {
	if isCanonicalID(pin) {
		return runs.Pair{}, pinBare
	}
	cut := strings.LastIndexByte(pin, '-')
	if cut < 0 || !isCanonicalID(pin[:cut]) {
		return runs.Pair{}, pinOther
	}
	fence, err := strconv.ParseInt(pin[cut+1:], 10, 64)
	if err != nil || fence <= 0 || strconv.FormatInt(fence, 10) != pin[cut+1:] {
		return runs.Pair{}, pinMalformed
	}
	return runs.Pair{Assignment: uuid.MustParse(pin[:cut]), Fence: fence}, pinOfPair
}

// isCanonicalID says whether text is a UUID in the form uuid.UUID.String writes.
func isCanonicalID(text string) bool {
	id, err := uuid.Parse(text)
	return err == nil && id.String() == text
}

// UnpinStale removes every pin of a pair held does not answer for and every bare id's; it keeps
// every other pin and answers those that name an id with a suffix that is no fence, for the
// caller to say.
func (e *executions) UnpinStale(ctx context.Context, held func(pair runs.Pair) bool) ([]string, error) {
	var malformed []string
	err := e.objects.UnpinAllBut(ctx, func(pin string) bool {
		switch pair, kind := pinnedPair(pin); kind {
		case pinOfPair:
			return held(pair)
		case pinBare:
			return false
		case pinMalformed:
			malformed = append(malformed, pin)
			return true
		default:
			return true
		}
	})
	return malformed, err
}

func (e *executions) RemoveOrphanLogs(held func(run uuid.UUID) bool) error {
	return e.executor.RemoveOrphanLogs(held)
}

// RemoveLeftovers leaves the caches an earlier process set aside: no place waits for their
// removal, which may take long (RemoveSetAsideCaches, once the start is done).
func (e *executions) RemoveLeftovers(ctx context.Context) error {
	return e.executor.RemoveLeftovers(ctx)
}

func (e *executions) ContainerDied(containerID string) { e.executor.ContainerDied(containerID) }

func (e *executions) ContainerOOM(containerID string) { e.executor.ContainerOOM(containerID) }

func (e *executions) Resync(ctx context.Context) { e.executor.Resync(ctx) }

// InstallRunner copies the agent's own binary to `<agent directory>/bin/builder-<version>`, the
// runner every sandbox mounts read-only (B87), and answers its path. The copy is written beside
// it, synced and renamed into place: a sandbox that still mounts an older copy keeps it.
func InstallRunner(agentDirectory, version string) (string, error) {
	executable, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("the agent's own binary: %w", err)
	}
	directory := filepath.Join(agentDirectory, "bin")
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return "", fmt.Errorf("create the runner's directory: %w", err)
	}
	target := filepath.Join(directory, "builder-"+version)
	staged, err := os.CreateTemp(directory, ".builder-")
	if err != nil {
		return "", fmt.Errorf("stage the runner: %w", err)
	}
	defer func() { _ = os.Remove(staged.Name()) }() // renamed away on success
	source, err := os.Open(executable)              //nolint:gosec // G304: the agent's own binary
	if err != nil {
		_ = staged.Close()
		return "", fmt.Errorf("open the agent's own binary: %w", err)
	}
	_, copyErr := io.Copy(staged, source)
	err = errors.Join(copyErr, source.Close(), staged.Chmod(0o555), staged.Sync(), staged.Close())
	if err != nil {
		return "", fmt.Errorf("copy the runner: %w", err)
	}
	if err := os.Rename(staged.Name(), target); err != nil {
		return "", fmt.Errorf("install the runner: %w", err)
	}
	return target, nil
}
