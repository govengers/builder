// Package docker is builder's client of the container runtime (ARC-005): it creates, runs and
// removes the sandbox of a job (design B20, B70) by driving the runtime's command line, docker
// or a compatible one, and tells how the command ended by asking the runtime for the
// container's state (B63), never by an exit status alone.
package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
)

// The fixed parts of every sandbox (B70).
const (
	// RunLabel names the run a container or network belongs to; reconciliation finds them by it.
	RunLabel = "builder.run"
	// InstanceLabel names the server that made it: a server reconciles only its own (B66), so
	// two servers, or a server and a test suite, can share one runtime.
	InstanceLabel = "builder.instance"
	user          = "1000:1000"
	workspace     = "/workspace"
	home          = "/home/builder"
)

// The bounds of the runtime's own work.
const (
	// stopGrace is how long a stopped command may take to exit before it is killed.
	stopGrace = 5 * time.Second
	// cleanupTimeout bounds stopping and removing a sandbox, which runs after its run's context
	// may have ended.
	cleanupTimeout = 30 * time.Second
)

// Options configures the Sandboxes. Runner, Program and Instance are required, the limits
// positive; Instance names this server among the runtime's users (InstanceLabel);
// Labels are added to every container and network (the tests mark theirs); AfterFunc is
// time.AfterFunc unless a test replaces the clock; ExitBound is eventsBound unless a test
// shortens the wait for an exit after the attachment's end (B63).
type Options struct {
	Runner      process.Runner
	Program     string
	CPUs        int
	MemoryBytes int64
	Processes   int
	// TmpfsBytes is the size of the tmpfs every sandbox mounts at /tmp, 0 for none (B70); it must fit
	// half of MemoryBytes (model.CheckSandboxTmpfs).
	TmpfsBytes int64
	Instance   string
	Labels     map[string]string
	AfterFunc  func(delay time.Duration, work func()) (stop func() bool)
	ExitBound  time.Duration
	// Socket is the runtime's Engine API (a unix socket's path, EngineSocket): the image's digest
	// of an answer (B74) is asked there in one round trip, and every command line runs pinned to
	// it; empty asks the command line, as its environment and configuration say.
	Socket string
}

// Sandboxes create, run and remove the sandboxes of jobs.
type Sandboxes struct {
	options Options
	engine  *engine
	// watches are the event streams of the created sandboxes, opened before each create (B63).
	mutex   sync.Mutex
	watches map[uuid.UUID]*eventWatch
}

// New checks the options.
func New(options *Options) (*Sandboxes, error) {
	if options == nil || options.Runner == nil || options.Program == "" || options.Instance == "" || options.CPUs < 1 || options.MemoryBytes < 1 || options.Processes < 1 {
		return nil, errors.New("docker: Options needs the Runner, the Program, the Instance and positive CPUs, MemoryBytes and Processes")
	}
	if err := model.CheckSandboxTmpfs(options.TmpfsBytes, options.MemoryBytes); err != nil { // bytes as the caller set them
		return nil, fmt.Errorf("docker: TmpfsBytes %d of MemoryBytes %d: %w", options.TmpfsBytes, options.MemoryBytes, err)
	}
	resolved := *options
	if resolved.AfterFunc == nil {
		resolved.AfterFunc = func(delay time.Duration, work func()) func() bool { return time.AfterFunc(delay, work).Stop }
	}
	if resolved.ExitBound <= 0 {
		resolved.ExitBound = eventsBound
	}
	if resolved.Socket != "" {
		// One engine for both paths: the Engine API's lookups and every command line (B74).
		resolved.Runner = pinnedRunner{Runner: resolved.Runner, environment: pinnedEnvironment(os.Environ(), resolved.Socket)}
	}
	return &Sandboxes{options: resolved, engine: newEngine(resolved.Socket), watches: map[uuid.UUID]*eventWatch{}}, nil
}

// Create makes the sandbox of a job: the image, pulled when missing, a network of the run's own
// and the container, not started. It fails with model.ErrImageMissing or
// model.ErrSandboxNotStarted when the job cannot run, with any other error when the runtime
// failed. What it created before a failure stays for Remove. The sandbox carries the times of its
// steps (B8): each step's boundary is its return, stamped before its error counts, so a failed
// creation carries the steps it attempted.
func (s *Sandboxes) Create(ctx context.Context, job model.Job, log io.Writer) (model.Sandbox, error) {
	measured := model.Sandbox{Job: job}
	digest, err := job.ImageDigest, error(nil)
	if digest == "" {
		digest, err = s.image(ctx, job.Image, log)
	}
	measured.ImageDigest, measured.ImageReady = digest, time.Now()
	if err != nil {
		return measured, err
	}
	network := name(job.Run)
	_, err = s.docker(ctx, nil, append([]string{"network", "create"}, append(s.labels(job.Run), network)...)...)
	measured.NetworkCreated = time.Now()
	if err != nil {
		return measured, fmt.Errorf("create the network of run %s: %w", job.Run, err)
	}
	// The container's event stream is open before the container exists; its create event proves
	// that the stream covers the container's whole life, so no oom or die can be missed (B63).
	events := s.watchEvents(ctx, name(job.Run))
	output, err := s.docker(ctx, nil, s.createArguments(job, network, digest)...)
	measured.ContainerCreated = time.Now()
	if err == nil {
		// Only this container's events count: an earlier container of the same name replayed by
		// --since has another id.
		events.own(strings.TrimSpace(string(output)))
	}
	if err == nil && !events.waitCreated(eventsBound) {
		events.close()
		return measured, fmt.Errorf("create the sandbox of run %s: %w: the runtime's events never showed its creation", job.Run, model.ErrSandboxNotStarted)
	}
	if err != nil {
		events.close()
	} else {
		s.keep(job.Run, events)
	}
	switch {
	case err != nil && errors.Is(s.inspect(ctx, "image", digest, &struct{}{}), errNoSuchObject):
		return measured, fmt.Errorf("create the sandbox of run %s: %w: %w", job.Run, model.ErrImageMissing, err)
	case err != nil && process.ExitCode(err) > 0:
		return measured, fmt.Errorf("create the sandbox of run %s: %w: %w", job.Run, model.ErrSandboxNotStarted, err)
	case err != nil:
		return measured, fmt.Errorf("create the sandbox of run %s: %w", job.Run, err)
	}
	measured.Container = strings.TrimSpace(string(output))
	return measured, nil
}

// Image answers the id of an image, the digest of what runs, pulling it when the runtime lacks it:
// Create's first step, for a caller that needs the digest before the job (B70: a sandbox's
// tool-dependent caches are the image's), which then names it in model.Job.ImageDigest.
func (s *Sandboxes) Image(ctx context.Context, image string, log io.Writer) (string, error) {
	return s.image(ctx, image, log)
}

// image answers the id of the job's image, the digest of what runs, pulling it when the runtime
// lacks it.
func (s *Sandboxes) image(ctx context.Context, image string, log io.Writer) (string, error) {
	digest, err := s.imageID(ctx, image)
	if !errors.Is(err, errNoSuchObject) {
		return digest, err
	}
	fmt.Fprintf(log, "[builder] pulling the image %s\n", image)
	wideevent.FromContext(ctx).Bool("sandbox.pulled", true)
	if _, err := s.docker(ctx, nil, "pull", "--quiet", "--", image); err != nil {
		if process.ExitCode(err) > 0 {
			return "", fmt.Errorf("pull %s: %w: %w", image, model.ErrImageMissing, err)
		}
		return "", fmt.Errorf("pull %s: %w", image, err)
	}
	digest, err = s.imageID(ctx, image)
	if errors.Is(err, errNoSuchObject) {
		return "", fmt.Errorf("inspect %s: %w: %w", image, model.ErrImageMissing, err)
	}
	return digest, err
}

// LocalImageDigest answers the id of an image the runtime holds, without pulling it: present is
// false for an image the runtime does not hold (B74: such a run is not answered from the record).
func (s *Sandboxes) LocalImageDigest(ctx context.Context, image string) (string, bool, error) {
	digest, err := s.engineImageID(ctx, image)
	if errors.Is(err, errNoSuchObject) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return digest, true, nil
}

// engineImageID is the image's id from the Engine API, or from the command line without a socket
// or when the API fails otherwise than with "no such image": both answer the same id.
func (s *Sandboxes) engineImageID(ctx context.Context, image string) (string, error) {
	if s.engine == nil {
		return s.imageID(ctx, image)
	}
	digest, err := s.engine.imageID(ctx, image)
	if err == nil || errors.Is(err, errNoSuchObject) || ctx.Err() != nil {
		return digest, err
	}
	wideevent.FromContext(ctx).Err("runtime.engine_error", err).Bool("degraded", true)
	return s.imageID(ctx, image)
}

func (s *Sandboxes) imageID(ctx context.Context, image string) (string, error) {
	var inspected struct {
		ID string `json:"Id"`
	}
	if err := s.inspect(ctx, "image", image, &inspected); err != nil {
		return "", err
	}
	return inspected.ID, nil
}

// createArguments are the flags of B70; the container runs the image by its id, so the digest
// recorded is the image that ran.
func (s *Sandboxes) createArguments(job model.Job, network, digest string) []string {
	arguments := []string{"create", "--name", name(job.Run), "--network", network}
	arguments = append(arguments, s.Policy()...)
	arguments = append(arguments, "--mount", "type=bind,source="+job.Workspace+",target="+workspace)
	for _, cache := range job.Caches {
		arguments = append(arguments, "--mount", "type=bind,source="+cache.Path+",target=/cache/"+cache.Name)
	}
	arguments = append(arguments, "--env", "BUILDER_RUN_ID="+job.Run.String())
	for _, variable := range job.Shard.Variables() {
		arguments = append(arguments, "--env", variable)
	}
	arguments = append(arguments, s.labels(job.Run)...)
	arguments = append(arguments, "--entrypoint", job.Command[0], digest)
	return append(arguments, job.Command[1:]...)
}

// Policy is every argument of a sandbox's create that is the same for every run: its limits, its
// user and its fixed environment (B70). It goes into the execution policy's fingerprint (B74), so
// a change of any of them makes the record's earlier verdicts no answer.
func (s *Sandboxes) Policy() []string {
	arguments := []string{
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--pids-limit", strconv.Itoa(s.options.Processes),
		"--cpus", strconv.Itoa(s.options.CPUs),
		"--memory", strconv.FormatInt(s.options.MemoryBytes, 10), "--memory-swap", strconv.FormatInt(s.options.MemoryBytes, 10),
		// No --init (B70): the runtime's own error and the container's state are what says a
		// command did not start or was killed for memory, never the sandbox's output.
		"--user", user, "--workdir", workspace,
		"--env", "HOME=" + home, "--env", "CI=true",
	}
	if s.options.TmpfsBytes > 0 {
		arguments = append(arguments, "--tmpfs", model.SandboxTmpfsPath+":"+model.SandboxTmpfsOptions(s.options.TmpfsBytes))
	}
	for _, cache := range model.SandboxCaches {
		arguments = append(arguments, "--env", cache.Variable+"=/cache/"+cache.Name)
	}
	return arguments
}

// Run starts the sandbox's command with its output in log and waits for its end. The job's
// timeout is the server's: when it passes, the command is stopped and ends TimedOut. A ctx that
// ends removes the container, and the command ends Cancelled. How the command ended is the
// runtime's word (B63): the container's state, and the oom and die events of the container,
// read from a stream opened before the container starts. The error is the runtime's failure.
func (s *Sandboxes) Run(ctx context.Context, sandbox model.Sandbox, log io.Writer) (model.Termination, error) {
	if ctx.Err() != nil {
		return model.Termination{Kind: model.TerminationCancelled}, nil
	}
	events := s.taken(sandbox.Job.Run)
	if events == nil {
		return model.Termination{Kind: model.TerminationLost, Detail: "lost the runtime's events"}, nil
	}
	defer events.close()
	attachment, endAttachment := context.WithCancel(context.WithoutCancel(ctx))
	defer endAttachment()
	stops := &stopper{sandboxes: s, container: sandbox.Container, attached: attachment.Done(), endAttachment: endAttachment}
	stops.running.Add(2)
	settleTimer := s.options.AfterFunc(sandbox.Job.Timeout, func() { stops.timedOut(ctx) })
	settleCancel := context.AfterFunc(ctx, func() { stops.cancelled(ctx) })
	started := time.Now()
	// The attached start ends with the container; a timeout stops it, a cancel removes it, and
	// either one ends the attachment after a bound if the runtime does not (stopper).
	_, startError := s.docker(attachment, log, "start", "--attach", sandbox.Container)
	// The deadline is settled at the command's end, before anything is asked of the runtime.
	stops.settle(settleTimer, settleCancel)
	wideevent.FromContext(ctx).Duration("sandbox.duration", time.Since(started))
	if ctx.Err() != nil {
		return model.Termination{Kind: model.TerminationCancelled}, nil
	}
	return s.verdict(ctx, events, &ending{
		container: sandbox.Container, deadline: started.Add(sandbox.Job.Timeout), startError: startError, timedOut: stops.hasTimedOut(),
	})
}

// ending is what a run's verdict is read from once its attachment ended (B63): the container,
// the recipe's deadline, the attachment's error, and, as the verdict is read, the container's
// state and whether the run timed out or was cancelled.
type ending struct {
	container  string
	deadline   time.Time
	startError error
	state      containerState
	timedOut   bool
	cancelled  bool
}

// verdict gathers the evidence of how the attached command ended (B63) and hands it to decide:
// the runtime's state once the attachment ended, the exit awaited when the state does not show
// it yet (awaitExit), the state read once more when the bound passed, what the stream showed, and
// whether the deadline stopped the container. It decides nothing itself.
func (s *Sandboxes) verdict(ctx context.Context, events *eventWatch, end *ending) (model.Termination, error) {
	// One bound from the attachment's end for everything that follows, every runtime call in it
	// included: a runtime that stops answering ends the run errored, never holds it.
	bounded, cancel := context.WithTimeout(ctx, s.options.ExitBound)
	defer cancel()
	var err error
	end.state, err = s.state(bounded, end.container)
	if err == nil && !end.state.notStarted() && end.state.Status != exitedStatus {
		err = s.awaitExit(bounded, events, end)
	}
	if err != nil && ctx.Err() != nil && !end.cancelled {
		end.cancelled = true // the run's cancel or the server's stop came during a runtime call
		s.removeCancelled(ctx, end.container)
	}
	if !end.cancelled && ctx.Err() == nil && bounded.Err() != nil && (err != nil || end.state.Status != exitedStatus) {
		// The bound passed: the state is read once more, under a budget of its own, so an exit
		// that came without its die still decides.
		err = s.readAtTheBound(ctx, end)
	}
	return decide(evidence{
		cancelled: end.cancelled, state: end.state, stateRead: err == nil, removed: errors.Is(err, errNoSuchObject),
		unanswered: errors.Is(err, errStoppedAnswering), sawOOM: events.sawOOM(), stopped: end.timedOut,
		deadline: end.deadline, startError: end.startError, failure: err,
	})
}

// evidence is what the verdict of a run's sandbox is decided from (B63).
type evidence struct {
	cancelled  bool           // the run's cancel or the server's stop
	state      containerState // the deciding state, when stateRead
	stateRead  bool
	removed    bool // the container was gone when its state was read
	unanswered bool // the runtime did not answer within the bound and the read at its end
	sawOOM     bool // the stream showed an oom event of the container
	stopped    bool // the recipe's deadline stopped the container (the attachment's timer or the exit wait)
	deadline   time.Time
	startError error
	failure    error // the last read's error, when it failed
}

// decide is the one precedence of a run's verdict (B63): cancelled; a kill for memory
// (State.OOMKilled of the deciding state or an oom event the stream showed), errored; a container
// that did not start; timed out (by the runtime's FinishedAt against the deadline when the state
// is exited, by the deadline's stop otherwise); the exit; then lost (removed, unanswered, still
// running, any other state). A read that failed otherwise is the runtime's failure, after every
// kind its evidence allows.
func decide(found evidence) (model.Termination, error) {
	switch {
	case found.cancelled:
		return model.Termination{Kind: model.TerminationCancelled}, nil
	case found.sawOOM || found.stateRead && found.state.OOMKilled:
		return model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: found.state.ExitCode}, nil
	case found.stateRead && found.state.Error != "":
		return model.Termination{Kind: model.TerminationNotStarted, ExitCode: found.state.ExitCode, Detail: found.state.Error}, nil
	case found.stateRead && found.state.notStarted():
		detail := "the container never ran"
		if found.startError != nil {
			detail = found.startError.Error()
		}
		return model.Termination{Kind: model.TerminationNotStarted, Detail: detail}, nil
	case found.timedOut():
		return model.Termination{Kind: model.TerminationTimedOut, ExitCode: found.state.ExitCode}, nil
	case found.stateRead && found.state.Status == exitedStatus:
		return model.Termination{Kind: model.TerminationExited, ExitCode: found.state.ExitCode}, nil
	case found.removed:
		return model.Termination{Kind: model.TerminationLost, Detail: "the container was removed"}, nil
	case found.unanswered:
		return model.Termination{Kind: model.TerminationLost, Detail: errStoppedAnswering.Error()}, nil
	case !found.stateRead:
		return model.Termination{}, errors.Join(found.failure, found.startError)
	case found.state.Running:
		return model.Termination{Kind: model.TerminationLost, Detail: "the runtime stopped reporting the running container"}, nil
	default:
		// removing, dead, paused, ...: no exit the recipe's verdict can come from (B14)
		return model.Termination{Kind: model.TerminationLost, Detail: "the container is " + found.state.Status + ", not exited"}, nil
	}
}

// timedOut is timed out by evidence, not by which timer fired first: an exited state with its
// FinishedAt is timed out when that is after the deadline (the runtime and the server share the
// host's clock, B63); otherwise the deadline's stop decides.
func (found evidence) timedOut() bool {
	if found.stateRead && found.state.Status == exitedStatus {
		if finished, read := found.state.finishedAt(); read {
			return finished.After(found.deadline)
		}
	}
	return found.stopped
}

// exitedStatus is the state of a container whose process ended.
const exitedStatus = "exited"

// awaitExit waits for the exit of a container the attachment left before the runtime recorded
// it (B63), until ctx's deadline (the verdict's one bound, every runtime call included): on the container's die it reads the state,
// which decides; on the stream's end without a die it reads the state and, still not exited,
// waits on without the stream; at the recipe's deadline, inside the bound, it reads the state,
// and a container still not exited is stopped and timed out; the context's end removes the
// container and the run is cancelled. It never polls: every read follows an event, the deadline
// or the bound.
func (s *Sandboxes) awaitExit(ctx context.Context, events *eventWatch, end *ending) error {
	bound, _ := ctx.Deadline()
	streamOpen := true
	for end.state.Status != exitedStatus && time.Now().Before(bound) {
		wake := bound
		if !end.timedOut && end.deadline.Before(wake) {
			wake = end.deadline
		}
		ended, done := events.waitUntil(ctx, wake, streamOpen)
		if done {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil // the bound: the last state read decides
			}
			s.removeCancelled(ctx, end.container)
			end.cancelled = true
			return nil
		}
		streamOpen = streamOpen && !ended
		if err := s.readAndStopAtDeadline(ctx, end); err != nil {
			return err
		}
		if ended && events.sawDie() {
			return nil // the state read after the container's die decides, whatever it says
		}
	}
	return nil
}

// readAndStopAtDeadline reads the container's state; one that has not exited when the recipe's
// deadline has passed is stopped and read again: the run timed out (B63).
func (s *Sandboxes) readAndStopAtDeadline(ctx context.Context, end *ending) error {
	var err error
	if end.state, err = s.state(ctx, end.container); err != nil {
		return err
	}
	if end.state.Status == exitedStatus || end.timedOut || time.Now().Before(end.deadline) {
		return nil
	}
	end.timedOut = true
	// ctx, not stop's own cleanup context: the stop is a call inside the verdict's bound.
	if _, err := s.docker(ctx, nil, "stop", "--time", strconv.Itoa(int(stopGrace/time.Second)), "--", end.container); err != nil {
		wideevent.FromContext(ctx).Err("sandbox.stop_error", err)
	}
	end.state, err = s.state(ctx, end.container)
	return err
}

// finalReadBudget bounds the one read of the state at the end of the verdict's bound (B63).
const finalReadBudget = 5 * time.Second

// readAtTheBound reads the container's state once more after the verdict's bound passed;
// errStoppedAnswering when the runtime does not answer within finalReadBudget.
func (s *Sandboxes) readAtTheBound(ctx context.Context, end *ending) error {
	reading, cancel := context.WithTimeout(ctx, finalReadBudget)
	defer cancel()
	state, err := s.state(reading, end.container)
	if err != nil {
		if errors.Is(err, errNoSuchObject) {
			return err
		}
		return errors.Join(errStoppedAnswering, err)
	}
	end.state = state
	return nil
}

// errStoppedAnswering is a runtime that did not answer within the verdict's bound (B63).
var errStoppedAnswering = errors.New("the runtime stopped answering")

// removeCancelled removes the container of a run whose context ended, as every cancel does; its
// own bound, the removal's.
func (s *Sandboxes) removeCancelled(ctx context.Context, container string) {
	if err := s.remove(context.WithoutCancel(ctx), container); err != nil {
		wideevent.FromContext(ctx).Err("sandbox.remove_error", err)
	}
}

// attachmentGrace is how long an attachment may outlive a stop or a removal of its container
// before it is cut: the runtime normally ends it at once.
const attachmentGrace = stopGrace + 10*time.Second

// stopper stops a container for its timeout or removes it for a cancel, on the goroutines of the
// timer and of ctx, and lets Run wait for both before it returns, so none outlives Run or writes
// to its event late (LOG-008). Both count in running from the start; settle counts off the ones
// that never fired.
type stopper struct {
	sandboxes     *Sandboxes
	container     string
	attached      <-chan struct{}
	endAttachment context.CancelFunc
	running       sync.WaitGroup
	timeout       atomic.Bool
}

func (s *stopper) timedOut(ctx context.Context) {
	defer s.running.Done()
	s.timeout.Store(true)
	s.sandboxes.stop(ctx, s.container)
	s.boundAttachment()
}

func (s *stopper) cancelled(ctx context.Context) {
	defer s.running.Done()
	if err := s.sandboxes.remove(ctx, s.container); err != nil {
		wideevent.FromContext(ctx).Err("sandbox.remove_error", err)
	}
	s.boundAttachment()
}

// boundAttachment ends the attachment once its grace passed: a runtime that does not end it on a
// stop must not hold the execution or the server's shutdown (LAY-003).
func (s *stopper) boundAttachment() {
	timer := time.NewTimer(attachmentGrace)
	defer timer.Stop()
	select {
	case <-timer.C:
		s.endAttachment()
	case <-s.attached:
	}
}

// settle disarms the timer and the cancel, ends the attachment and waits for a stop that runs.
func (s *stopper) settle(timer func() bool, cancel func() bool) {
	if timer() {
		s.running.Done()
	}
	if cancel() {
		s.running.Done()
	}
	s.endAttachment()
	s.running.Wait()
}

func (s *stopper) hasTimedOut() bool { return s.timeout.Load() }

// containerState is the part of `docker container inspect` that says how the command ended.
type containerState struct {
	Status     string `json:"Status"`
	Running    bool   `json:"Running"`
	OOMKilled  bool   `json:"OOMKilled"`
	ExitCode   int    `json:"ExitCode"`
	Error      string `json:"Error"`
	StartedAt  string `json:"StartedAt"`
	FinishedAt string `json:"FinishedAt"`
}

// finishedAt is the container's exit time, when the runtime recorded one.
func (c containerState) finishedAt() (time.Time, bool) {
	finished, err := time.Parse(time.RFC3339Nano, c.FinishedAt)
	if err != nil || c.FinishedAt == neverStarted {
		return time.Time{}, false
	}
	return finished, true
}

// neverStarted is the StartedAt of a container that never ran.
const neverStarted = "0001-01-01T00:00:00Z"

// notStarted says whether the state is one of a container that never ran.
func (c containerState) notStarted() bool {
	return c.Error != "" || c.StartedAt == neverStarted || c.Status == "created"
}

// errNoSuchObject is a container or image the runtime does not know.
var errNoSuchObject = errors.New("no such object")

// inspect reads `docker <kind> inspect` as JSON. An object is absent only by inspect's own
// answer: exit status 1 and the runtime's "No such <kind>" on standard error for exactly that
// kind; any other failure (the daemon, authorisation, a server error) is an error (ERR-005).
func (s *Sandboxes) inspect(ctx context.Context, kind, object string, into any) error {
	result, err := s.options.Runner.Run(ctx, process.Invocation{Program: s.options.Program, Arguments: []string{kind, "inspect", "--", object}})
	if err != nil {
		if process.ExitCode(err) == 1 && strings.Contains(string(result.Stderr), "No such "+kind) {
			return fmt.Errorf("inspect %s %s: %w", kind, object, errNoSuchObject)
		}
		return fmt.Errorf("inspect %s %s: %w", kind, object, err)
	}
	var objects []json.RawMessage
	if err := json.Unmarshal(bytes.TrimSpace(result.Stdout), &objects); err != nil || len(objects) == 0 {
		return fmt.Errorf("inspect %s %s: an answer that names no object: %w", kind, object, errors.Join(err, errUnexpectedAnswer))
	}
	if err := json.Unmarshal(objects[0], into); err != nil {
		return fmt.Errorf("inspect %s %s: decode: %w", kind, object, err)
	}
	return nil
}

// errUnexpectedAnswer is an answer of the runtime outside its contract.
var errUnexpectedAnswer = errors.New("unexpected answer of the runtime")

func (s *Sandboxes) state(ctx context.Context, container string) (containerState, error) {
	var inspected struct {
		State containerState `json:"State"`
	}
	err := s.inspect(ctx, "container", container, &inspected)
	return inspected.State, err
}

// stop stops the container within stopGrace and kills it then; a failure is recorded, the
// removal that follows is the cleanup that counts.
func (s *Sandboxes) stop(ctx context.Context, container string) {
	defer recordPanic(ctx)
	stopping, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if _, err := s.docker(stopping, nil, "stop", "--time", strconv.Itoa(int(stopGrace/time.Second)), "--", container); err != nil {
		wideevent.FromContext(ctx).Err("sandbox.stop_error", err)
	}
}

// remove kills and removes the container, also one that was only created and never started.
func (s *Sandboxes) remove(ctx context.Context, container string) error {
	defer recordPanic(ctx)
	removing, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	_, err := s.docker(removing, nil, "rm", "--force", "--volumes", "--", container)
	return err
}

// recordPanic records a panic of a stop, which runs on a goroutine of its own (CON-001).
func recordPanic(ctx context.Context) {
	if recovered := recover(); recovered != nil {
		wideevent.FromContext(ctx).Err("sandbox.stop_error", fmt.Errorf("panic: %v", recovered))
	}
}

// eventsMargin covers a clock of the runtime's that runs behind the server's.
const eventsMargin = time.Minute

// eventsBound bounds the wait for a container's create event after its create, and for its die
// event after its attachment ended.
const eventsBound = 30 * time.Second

// eventWatch is the runtime's event stream of one container, create, oom and die, opened before
// the container is created: whatever the kernel kills inside the container, under any process
// tree, shows as an oom event, and the die event ends the stream.
type eventWatch struct {
	mutex   sync.Mutex
	partial string
	id      string        // the container's id, once its create answered
	early   []streamEvent // events before the id was known
	created chan struct{}
	oom     bool
	died    bool
	cancel  context.CancelFunc
	ended   chan struct{}
}

// watchEvents opens the event stream of the container of that name. Its standard output carries
// the events alone; the runtime's diagnostics, bounded by the runner, are recorded when it fails.
func (s *Sandboxes) watchEvents(ctx context.Context, container string) *eventWatch {
	streaming, cancel := context.WithCancel(context.WithoutCancel(ctx))
	watch := &eventWatch{cancel: cancel, created: make(chan struct{}), ended: make(chan struct{})}
	since := strconv.FormatInt(time.Now().Add(-eventsMargin).Unix(), 10)
	go func() {
		defer close(watch.ended)
		defer recordPanic(ctx)
		// Standard error is left to the runner, which keeps a bounded part of it in the
		// *process.ExitError's text: the stream lives as long as the container.
		_, err := s.options.Runner.Run(streaming, process.Invocation{Program: s.options.Program, Stdout: watch, Arguments: []string{
			"events", "--since", since, "--filter", "type=container", "--filter", "container=" + container,
			"--filter", "event=create", "--filter", "event=oom", "--filter", "event=die", "--format", "{{.Action}} {{.Actor.ID}}",
		}})
		if err != nil && streaming.Err() == nil {
			wideevent.FromContext(ctx).Err("sandbox.events_error", err)
		}
	}()
	return watch
}

// streamEvent is one line of the stream: what happened to which container.
type streamEvent struct {
	action string
	id     string
}

// Write notes the events as the runtime streams them, whole lines only (a line may come in
// parts); the container's own die ends the stream.
func (e *eventWatch) Write(data []byte) (int, error) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	lines := strings.Split(e.partial+string(data), "\n")
	e.partial = lines[len(lines)-1]
	for _, line := range lines[:len(lines)-1] {
		action, id, _ := strings.Cut(strings.TrimSpace(line), " ")
		event := streamEvent{action: action, id: id}
		if e.id == "" {
			e.early = append(e.early, event)
			continue
		}
		e.apply(event)
	}
	return len(data), nil
}

// own makes id the container whose events count and applies the ones that came before.
func (e *eventWatch) own(id string) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.id = id
	for _, event := range e.early {
		e.apply(event)
	}
	e.early = nil
}

// apply notes an event of the owned container; the caller holds the mutex.
func (e *eventWatch) apply(event streamEvent) {
	if event.id != e.id {
		return
	}
	switch event.action {
	case "create":
		select {
		case <-e.created:
		default:
			close(e.created)
		}
	case "oom":
		e.oom = true
	case "die":
		e.died = true
		e.cancel()
	}
}

// waitCreated waits within bound for the container's create event; false when it did not come.
func (e *eventWatch) waitCreated(bound time.Duration) bool {
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-e.created:
		return true
	case <-e.ended:
		select {
		case <-e.created:
			return true
		default:
			return false
		}
	case <-timer.C:
		return false
	}
}

// waitUntil waits until the instant, the stream's end (its die, when watchEnd: a stream that
// ended once is not waited on again) or ctx's end, and answers whether the stream ended and
// whether ctx did.
func (e *eventWatch) waitUntil(ctx context.Context, instant time.Time, watchEnd bool) (ended, cancelled bool) {
	timer := time.NewTimer(time.Until(instant))
	defer timer.Stop()
	end := e.ended
	if !watchEnd {
		end = nil
	}
	select {
	case <-end:
		return true, false
	case <-ctx.Done():
		return false, true
	case <-timer.C:
		return false, false
	}
}

// sawDie says whether the stream showed the container's die.
func (e *eventWatch) sawDie() bool {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return e.died
}

// sawOOM says whether the stream showed an oom event of the container so far.
func (e *eventWatch) sawOOM() bool {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return e.oom
}

// close ends the stream and waits for it.
func (e *eventWatch) close() {
	e.cancel()
	<-e.ended
}

// keep holds a created sandbox's event stream for its Run.
func (s *Sandboxes) keep(run uuid.UUID, watch *eventWatch) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if previous, found := s.watches[run]; found {
		previous.cancel()
	}
	s.watches[run] = watch
}

// taken hands a sandbox's event stream to its Run, once; nil when the sandbox was not created
// here.
func (s *Sandboxes) taken(run uuid.UUID) *eventWatch {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	watch := s.watches[run]
	delete(s.watches, run)
	return watch
}

// Leftovers answers the containers and networks of this server's runs, by their ids, for the
// reconciliation at a start, when none of them runs (B66).
func (s *Sandboxes) Leftovers(ctx context.Context) ([]model.Leftover, error) {
	filters := []string{"--filter", "label=" + RunLabel, "--filter", "label=" + InstanceLabel + "=" + s.options.Instance}
	format := []string{"--format", `{{.ID}} {{.Label "` + RunLabel + `"}}`}
	containers, err := s.docker(ctx, nil, append(append([]string{"ps", "--all", "--no-trunc"}, filters...), format...)...)
	if err != nil {
		return nil, fmt.Errorf("list the leftover containers: %w", err)
	}
	networks, err := s.docker(ctx, nil, append(append([]string{"network", "ls", "--no-trunc"}, filters...), format...)...)
	if err != nil {
		return nil, fmt.Errorf("list the leftover networks: %w", err)
	}
	byRun := map[uuid.UUID]*model.Leftover{}
	collect := func(listing []byte, add func(leftover *model.Leftover, id string)) {
		for line := range strings.Lines(string(listing)) {
			id, label, _ := strings.Cut(strings.TrimSpace(line), " ")
			run, err := uuid.Parse(label)
			if err != nil || id == "" {
				continue
			}
			if byRun[run] == nil {
				byRun[run] = &model.Leftover{Run: run}
			}
			add(byRun[run], id)
		}
	}
	collect(containers, func(leftover *model.Leftover, id string) { leftover.Containers = append(leftover.Containers, id) })
	collect(networks, func(leftover *model.Leftover, id string) { leftover.Networks = append(leftover.Networks, id) })
	leftovers := make([]model.Leftover, 0, len(byRun))
	for _, run := range slices.SortedFunc(maps.Keys(byRun), func(left, right uuid.UUID) int { return strings.Compare(left.String(), right.String()) }) {
		leftovers = append(leftovers, *byRun[run])
	}
	return leftovers, nil
}

// RemoveLeftover removes exactly the leftover's containers and networks by their ids, never a
// sandbox of the same run made since; one already gone is no error.
func (s *Sandboxes) RemoveLeftover(ctx context.Context, leftover model.Leftover) error {
	removing, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	var failures []error
	for _, container := range leftover.Containers {
		failures = append(failures, s.removeGone(removing, "container", []string{"rm", "--force", "--volumes", "--", container}))
	}
	for _, network := range leftover.Networks {
		failures = append(failures, s.removeGone(removing, "network", []string{"network", "rm", "--force", "--", network}))
	}
	if err := errors.Join(failures...); err != nil {
		return fmt.Errorf("remove the leftover of run %s: %w", leftover.Run, err)
	}
	return nil
}

// removeGone runs a forced removal, which the runtime answers with success for an object that is
// gone; an older runtime's "No such container" or "network ... not found" means gone too, so a
// removal whose answer was lost succeeds when it is tried again.
func (s *Sandboxes) removeGone(ctx context.Context, kind string, arguments []string) error {
	result, err := s.options.Runner.Run(ctx, process.Invocation{Program: s.options.Program, Arguments: arguments})
	if err == nil || process.ExitCode(err) != 1 {
		return err
	}
	stderr := string(result.Stderr)
	if strings.Contains(stderr, "No such "+kind) || (kind == "network" && strings.Contains(stderr, "not found")) {
		return nil
	}
	return err
}

// Remove removes every container and network of the run, found by its label: after the run,
// after a failed create, and for a run the server restarted under (B66). Nothing left is no
// error.
func (s *Sandboxes) Remove(ctx context.Context, run uuid.UUID) error {
	if watch := s.taken(run); watch != nil {
		watch.close() // a sandbox created and never run
	}
	removing, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	filters := []string{"--filter", "label=" + RunLabel + "=" + run.String(), "--filter", "label=" + InstanceLabel + "=" + s.options.Instance}
	containers, err := s.docker(removing, nil, append([]string{"ps", "--all", "--quiet"}, filters...)...)
	if err != nil {
		return fmt.Errorf("list the containers of run %s: %w", run, err)
	}
	if found := strings.Fields(string(containers)); len(found) > 0 {
		if _, err := s.docker(removing, nil, append([]string{"rm", "--force", "--volumes"}, found...)...); err != nil {
			return fmt.Errorf("remove the containers of run %s: %w", run, err)
		}
	}
	networks, err := s.docker(removing, nil, append([]string{"network", "ls", "--quiet"}, filters...)...)
	if err != nil {
		return fmt.Errorf("list the networks of run %s: %w", run, err)
	}
	if found := strings.Fields(string(networks)); len(found) > 0 {
		if _, err := s.docker(removing, nil, append([]string{"network", "rm"}, found...)...); err != nil {
			return fmt.Errorf("remove the networks of run %s: %w", run, err)
		}
	}
	return nil
}

func (s *Sandboxes) labels(run uuid.UUID) []string {
	labels := []string{"--label", RunLabel + "=" + run.String(), "--label", InstanceLabel + "=" + s.options.Instance}
	for _, key := range slices.Sorted(maps.Keys(s.options.Labels)) {
		labels = append(labels, "--label", key+"="+s.options.Labels[key])
	}
	return labels
}

// docker runs one command of the runtime; output, when given, gets stdout and stderr.
func (s *Sandboxes) docker(ctx context.Context, output io.Writer, arguments ...string) ([]byte, error) {
	result, err := s.options.Runner.Run(ctx, process.Invocation{Program: s.options.Program, Arguments: arguments, Stdout: output, Stderr: output})
	return result.Stdout, err
}

// MinimumReliableEngine is the oldest Docker Engine whose evidence of a kill for memory was
// measured complete (B63): on Engine 29.6.1 (containerd 2.2.5, cgroup v2) every one of 340 kills,
// of PID 1 and of a child, at once and later, came as an oom event before the exit and as
// State.OOMKilled at the first inspect after it; Engine 28.0.4 lost 15 to 27 % of them (no event,
// OOMKilled false, exit 137). Raise it when a newer measurement says so.
const MinimumReliableEngine = "29.6.1"

// EngineVersion answers the version of the runtime's engine.
func (s *Sandboxes) EngineVersion(ctx context.Context) (string, error) {
	output, err := s.docker(ctx, nil, "version", "--format", "{{.Server.Version}}")
	if err != nil {
		return "", fmt.Errorf("read the engine's version: %w", err)
	}
	return strings.TrimSpace(string(output)), nil
}

// ReportsEveryMemoryKill says whether an engine of version is at least MinimumReliableEngine. A
// version is major.minor.patch, then at most one of: build metadata after "+" ("29.6.1+dfsg1") or
// a distribution's revision after "-" and a digit ("29.6.1-0ubuntu3~24.04.2"), which keep the
// number; or a pre-release after "-" and a letter ("29.6.1-rc1"), which is below its release.
// Anything else is unreadable, and an unreadable version is below.
func ReportsEveryMemoryKill(version string) bool {
	have, preRelease, readable := versionOf(version)
	least, _, _ := versionOf(MinimumReliableEngine)
	if !readable {
		return false
	}
	order := slices.Compare(have, least)
	return order > 0 || order == 0 && !preRelease
}

// engineVersion is the form ReportsEveryMemoryKill reads.
var engineVersion = regexp.MustCompile(`^(\d+)\.(\d+)\.(\d+)(?:\+[0-9A-Za-z.~+-]+|-\d[0-9A-Za-z.~+-]*|(-[A-Za-z][0-9A-Za-z.-]*))?$`)

// versionOf reads a version's numbers and whether it is a pre-release.
func versionOf(version string) (numbers []int, preRelease, readable bool) {
	match := engineVersion.FindStringSubmatch(version)
	if match == nil {
		return nil, false, false
	}
	for _, part := range match[1:4] {
		number, err := strconv.Atoi(part)
		if err != nil {
			return nil, false, false
		}
		numbers = append(numbers, number)
	}
	return numbers, match[4] != "", true
}

// name is the container's and the network's name.
func name(run uuid.UUID) string { return "builder-run-" + run.String() }
