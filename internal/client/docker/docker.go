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
	RunLabel  = "builder.run"
	user      = "1000:1000"
	workspace = "/workspace"
	home      = "/home/builder"
)

// The bounds of the runtime's own work.
const (
	// stopGrace is how long a stopped command may take to exit before it is killed.
	stopGrace = 5 * time.Second
	// cleanupTimeout bounds stopping and removing a sandbox, which runs after its run's context
	// may have ended.
	cleanupTimeout = 30 * time.Second
)

// Options configures the Sandboxes. Runner and Program are required, the limits positive;
// Labels are added to every container and network (the tests mark theirs); AfterFunc is
// time.AfterFunc unless a test replaces the clock.
type Options struct {
	Runner      process.Runner
	Program     string
	CPUs        int
	MemoryBytes int64
	Processes   int
	Labels      map[string]string
	AfterFunc   func(delay time.Duration, work func()) (stop func() bool)
}

// Sandboxes create, run and remove the sandboxes of jobs.
type Sandboxes struct {
	options Options
}

// New checks the options.
func New(options *Options) (*Sandboxes, error) {
	if options == nil || options.Runner == nil || options.Program == "" || options.CPUs < 1 || options.MemoryBytes < 1 || options.Processes < 1 {
		return nil, errors.New("docker: Options needs the Runner, the Program and positive CPUs, MemoryBytes and Processes")
	}
	resolved := *options
	if resolved.AfterFunc == nil {
		resolved.AfterFunc = func(delay time.Duration, work func()) func() bool { return time.AfterFunc(delay, work).Stop }
	}
	return &Sandboxes{options: resolved}, nil
}

// Create makes the sandbox of a job: the image, pulled when missing, a network of the run's own
// and the container, not started. It fails with model.ErrImageMissing or
// model.ErrSandboxNotStarted when the job cannot run, with any other error when the runtime
// failed. What it created before a failure stays for Remove.
func (s *Sandboxes) Create(ctx context.Context, job model.Job, log io.Writer) (model.Sandbox, error) {
	digest, err := s.image(ctx, job.Image, log)
	if err != nil {
		return model.Sandbox{}, err
	}
	network := name(job.Run)
	if _, err := s.docker(ctx, nil, append([]string{"network", "create"}, append(s.labels(job.Run), network)...)...); err != nil {
		return model.Sandbox{}, fmt.Errorf("create the network of run %s: %w", job.Run, err)
	}
	output, err := s.docker(ctx, nil, s.createArguments(job, network, digest)...)
	switch {
	case err != nil && strings.Contains(err.Error(), "No such image"):
		return model.Sandbox{}, fmt.Errorf("create the sandbox of run %s: %w: %w", job.Run, model.ErrImageMissing, err)
	case err != nil && process.ExitCode(err) > 0:
		return model.Sandbox{}, fmt.Errorf("create the sandbox of run %s: %w: %w", job.Run, model.ErrSandboxNotStarted, err)
	case err != nil:
		return model.Sandbox{}, fmt.Errorf("create the sandbox of run %s: %w", job.Run, err)
	}
	return model.Sandbox{Job: job, Container: strings.TrimSpace(string(output)), ImageDigest: digest}, nil
}

// image answers the id of the job's image, the digest of what runs, pulling it when the runtime
// lacks it.
func (s *Sandboxes) image(ctx context.Context, image string, log io.Writer) (string, error) {
	digest, err := s.imageID(ctx, image)
	if err == nil || process.ExitCode(err) <= 0 {
		return digest, err
	}
	fmt.Fprintf(log, "[builder] pulling the image %s\n", image)
	wideevent.FromContext(ctx).Bool("sandbox.pulled", true)
	if _, err := s.docker(ctx, nil, "pull", "--quiet", image); err != nil {
		if process.ExitCode(err) > 0 {
			return "", fmt.Errorf("pull %s: %w: %w", image, model.ErrImageMissing, err)
		}
		return "", fmt.Errorf("pull %s: %w", image, err)
	}
	digest, err = s.imageID(ctx, image)
	if process.ExitCode(err) > 0 {
		return "", fmt.Errorf("inspect %s: %w: %w", image, model.ErrImageMissing, err)
	}
	return digest, err
}

func (s *Sandboxes) imageID(ctx context.Context, image string) (string, error) {
	output, err := s.docker(ctx, nil, "image", "inspect", "--format", "{{.Id}}", image)
	if err != nil {
		return "", fmt.Errorf("inspect %s: %w", image, err)
	}
	return strings.TrimSpace(string(output)), nil
}

// createArguments are the flags of B70; the container runs the image by its id, so the digest
// recorded is the image that ran.
func (s *Sandboxes) createArguments(job model.Job, network, digest string) []string {
	arguments := []string{
		"create", "--name", name(job.Run), "--network", network,
		"--cap-drop", "ALL", "--security-opt", "no-new-privileges",
		"--pids-limit", strconv.Itoa(s.options.Processes),
		"--cpus", strconv.Itoa(s.options.CPUs),
		"--memory", strconv.FormatInt(s.options.MemoryBytes, 10), "--memory-swap", strconv.FormatInt(s.options.MemoryBytes, 10),
		// --init: a recipe's command as PID 1 (just, a shell) does not reap its children (B70).
		"--user", user, "--workdir", workspace, "--init",
		"--mount", "type=bind,source=" + job.Workspace + ",target=" + workspace,
	}
	for _, cache := range job.Caches {
		arguments = append(arguments, "--mount", "type=bind,source="+cache.Path+",target=/cache/"+cache.Name)
	}
	environment := []string{"HOME=" + home, "CI=true", "BUILDER_RUN_ID=" + job.Run.String()}
	for _, cache := range job.Caches {
		environment = append(environment, cache.Variable+"=/cache/"+cache.Name)
	}
	for _, variable := range environment {
		arguments = append(arguments, "--env", variable)
	}
	arguments = append(arguments, s.labels(job.Run)...)
	arguments = append(arguments, "--entrypoint", job.Command[0], digest)
	return append(arguments, job.Command[1:]...)
}

// Run starts the sandbox's command with its output in log and waits for its end. The job's
// timeout is the server's: when it passes, the command is stopped and ends TimedOut. A ctx that
// ends stops the command too, which then ends Cancelled. The error is the runtime's failure.
func (s *Sandboxes) Run(ctx context.Context, sandbox model.Sandbox, log io.Writer) (model.Termination, error) {
	var timedOut atomic.Bool
	// The two stops run on goroutines of the timer and of ctx; Run waits for every one that
	// fired before it returns, so none outlives Run or writes to its event late (LOG-008).
	var stopping sync.WaitGroup
	stopping.Add(2)
	stopTimer := s.options.AfterFunc(sandbox.Job.Timeout, func() {
		defer stopping.Done()
		timedOut.Store(true)
		s.stop(ctx, sandbox.Container)
	})
	stopOnCancel := context.AfterFunc(ctx, func() {
		defer stopping.Done()
		s.stop(ctx, sandbox.Container)
	})
	defer func() {
		if stopTimer() {
			stopping.Done()
		}
		if stopOnCancel() {
			stopping.Done()
		}
		stopping.Wait()
	}()
	started := time.Now()
	// The attached start ends with the container: a timeout or a cancel stops the container, so
	// the start itself runs on a context that ends only for the server's shutdown.
	watched := &initWatch{log: log}
	_, startError := s.docker(context.WithoutCancel(ctx), watched, "start", "--attach", sandbox.Container)
	wideevent.FromContext(ctx).Duration("sandbox.duration", time.Since(started))
	if ctx.Err() != nil {
		return model.Termination{Kind: model.TerminationCancelled}, nil
	}
	state, err := s.state(ctx, sandbox.Container)
	if errors.Is(err, errNoSuchObject) {
		return model.Termination{Kind: model.TerminationLost, Detail: "the container was removed"}, nil
	}
	if err != nil {
		return model.Termination{}, errors.Join(err, startError)
	}
	if failure := watched.failure(); failure != "" && (state.ExitCode == commandNotFound || state.ExitCode == commandNotExecutable) {
		// --init ran, the recipe's command did not: the sandbox did not start (B63).
		return model.Termination{Kind: model.TerminationNotStarted, ExitCode: state.ExitCode, Detail: failure}, nil
	}
	if !state.OOMKilled && state.ExitCode != 0 && !timedOut.Load() {
		state.OOMKilled = s.killedForMemory(ctx, sandbox.Container, started)
	}
	return classify(state, timedOut.Load(), startError), nil
}

// eventsMargin covers a clock of the runtime's that runs behind the server's.
const eventsMargin = time.Minute

// killedForMemory asks the runtime whether the kernel killed a process of the container for
// memory while it ran. The container's state says so only for its first process, which under
// --init is the init, not the command's process the kernel picks: the runtime's oom events cover
// every process.
func (s *Sandboxes) killedForMemory(ctx context.Context, container string, started time.Time) bool {
	// The runtime may report the oom event after the exit: the events are read, past and live,
	// until the container's die event, which comes after any oom of it, or eventsBound.
	reading, cancel := context.WithTimeout(ctx, eventsBound)
	defer cancel()
	events := &eventLines{seen: cancel}
	_, err := s.docker(reading, events, "events", "--since", strconv.FormatInt(started.Add(-eventsMargin).Unix(), 10),
		"--filter", "type=container", "--filter", "container="+container, "--filter", "event=oom", "--filter", "event=die", "--format", "{{.Action}}")
	if err != nil && reading.Err() == nil {
		wideevent.FromContext(ctx).Err("sandbox.events_error", err)
	}
	oom, died := events.result()
	if !died {
		wideevent.FromContext(ctx).Bool("sandbox.events_incomplete", true)
	}
	return oom
}

// eventsBound bounds the wait for a container's die event.
const eventsBound = 10 * time.Second

// eventLines notes the oom and die events the runtime streams and ends the stream at the die.
type eventLines struct {
	mutex sync.Mutex
	oom   bool
	died  bool
	seen  context.CancelFunc
}

func (e *eventLines) Write(data []byte) (int, error) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	text := string(data)
	e.oom = e.oom || strings.Contains(text, "oom")
	if strings.Contains(text, "die") && !e.died {
		e.died = true
		e.seen()
	}
	return len(data), nil
}

func (e *eventLines) result() (oom, died bool) {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	return e.oom, e.died
}

// The exit statuses of an init process that could not execute the command.
const (
	commandNotFound      = 127
	commandNotExecutable = 126
)

// initFailurePrefix starts the line docker-init (tini) prints when it cannot execute the command.
const initFailurePrefix = "[FATAL tini ("

// initWatch passes the sandbox's output to log and keeps its first line when the init process
// reported that it could not execute the command: with --init that is an exit status, not the
// runtime's error.
type initWatch struct {
	log   io.Writer
	mutex sync.Mutex
	head  []byte
}

func (w *initWatch) Write(data []byte) (int, error) {
	w.mutex.Lock()
	if room := 512 - len(w.head); room > 0 {
		w.head = append(w.head, data[:min(room, len(data))]...)
	}
	w.mutex.Unlock()
	return w.log.Write(data)
}

func (w *initWatch) failure() string {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	line, _, _ := strings.Cut(string(w.head), "\n")
	if strings.HasPrefix(line, initFailurePrefix) {
		return line
	}
	return ""
}

// containerState is the part of `docker inspect` that says how the command ended.
type containerState struct {
	Status    string `json:"Status"`
	Running   bool   `json:"Running"`
	OOMKilled bool   `json:"OOMKilled"`
	ExitCode  int    `json:"ExitCode"`
	Error     string `json:"Error"`
	StartedAt string `json:"StartedAt"`
}

// neverStarted is the StartedAt of a container that never ran.
const neverStarted = "0001-01-01T00:00:00Z"

// classify reads the container's state (B63): the runtime's error or a container that never
// ran did not start, a kill for memory beats the exit status, a timeout beats an exit status.
func classify(state containerState, timedOut bool, startError error) model.Termination {
	switch {
	case state.Error != "":
		return model.Termination{Kind: model.TerminationNotStarted, ExitCode: state.ExitCode, Detail: state.Error}
	case state.StartedAt == neverStarted || state.Status == "created":
		detail := "the container never ran"
		if startError != nil {
			detail = startError.Error()
		}
		return model.Termination{Kind: model.TerminationNotStarted, Detail: detail}
	case state.OOMKilled:
		return model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: state.ExitCode}
	case state.Running:
		return model.Termination{Kind: model.TerminationLost, Detail: "the runtime stopped reporting the running container"}
	case timedOut:
		return model.Termination{Kind: model.TerminationTimedOut, ExitCode: state.ExitCode}
	default:
		return model.Termination{Kind: model.TerminationExited, ExitCode: state.ExitCode}
	}
}

// errNoSuchObject is the runtime's answer for a container, image or network it does not know.
var errNoSuchObject = errors.New("no such object")

func (s *Sandboxes) state(ctx context.Context, container string) (containerState, error) {
	output, err := s.docker(ctx, nil, "inspect", "--type", "container", "--format", "{{json .State}}", container)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "no such") {
			return containerState{}, fmt.Errorf("inspect %s: %w", container, errNoSuchObject)
		}
		return containerState{}, fmt.Errorf("inspect %s: %w", container, err)
	}
	var state containerState
	if err := json.Unmarshal(bytes.TrimSpace(output), &state); err != nil {
		return containerState{}, fmt.Errorf("inspect %s: decode the state: %w", container, err)
	}
	return state, nil
}

// stop stops the container within stopGrace and kills it then; a failure is recorded, the
// removal that follows is the cleanup that counts.
func (s *Sandboxes) stop(ctx context.Context, container string) {
	defer func() {
		if recovered := recover(); recovered != nil { // CON-001: the stop runs on a goroutine of its own
			wideevent.FromContext(ctx).Err("sandbox.stop_error", fmt.Errorf("panic: %v", recovered))
		}
	}()
	stopping, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if _, err := s.docker(stopping, nil, "stop", "--time", strconv.Itoa(int(stopGrace/time.Second)), container); err != nil {
		wideevent.FromContext(ctx).Err("sandbox.stop_error", err)
	}
}

// Remove removes every container and network of the run, found by its label: after the run,
// after a failed create, and for a run the server restarted under (B66). Nothing left is no
// error.
func (s *Sandboxes) Remove(ctx context.Context, run uuid.UUID) error {
	removing, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	filter := "label=" + RunLabel + "=" + run.String()
	containers, err := s.docker(removing, nil, "ps", "--all", "--quiet", "--filter", filter)
	if err != nil {
		return fmt.Errorf("list the containers of run %s: %w", run, err)
	}
	if found := strings.Fields(string(containers)); len(found) > 0 {
		if _, err := s.docker(removing, nil, append([]string{"rm", "--force", "--volumes"}, found...)...); err != nil {
			return fmt.Errorf("remove the containers of run %s: %w", run, err)
		}
	}
	networks, err := s.docker(removing, nil, "network", "ls", "--quiet", "--filter", filter)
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
	labels := []string{"--label", RunLabel + "=" + run.String()}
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

// name is the container's and the network's name.
func name(run uuid.UUID) string { return "builder-run-" + run.String() }
