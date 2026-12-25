package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// unitTimeoutGrace is how long past a unit's own -test.timeout its sandbox's timeout comes: the
// binary's timer normally ends the unit, with every goroutine's stack in its log; the agent's stop
// is the backstop for a binary that hangs past it (B123).
const unitTimeoutGrace = 30 * time.Second

// The fixed flags of a unit's test binary (B123): test2json mode on the runner's pipe, a panic for
// an os.Exit(0) as go test passes it, and the input log into the outputs.
var unitFlags = []string{"-test.v=test2json", "-test.paniconexit0", "-test.testlogfile=" + units.OutputsDirectory + "/" + execute.InputLogName}

// runFlags maps a recipe's run flags to the test binary's (B119): -shuffle=on and -short.
var runFlags = map[string]string{model.UnitFlagShuffle: "-test.shuffle=on", model.UnitFlagShort: "-test.short"}

// job is what an assignment's kind makes of its sandbox's job, and how its results are taken.
type job struct {
	command     []string
	environment []string
	directory   string
	timeout     time.Duration
	// own is the job's timer of its own, which ends it before its sandbox's: a unit's
	// -test.timeout; panicked is its log's word that it did. Zero and nil for a job that has none.
	own      time.Duration
	panicked *timeoutPanic
	inputs   []execute.Input
	output   func(data []byte) []byte
	// results takes the job's results after its execution, an outcome that replaces the execution's
	// when the agent could not take them; done ends what the job needs on the host.
	results func(ctx context.Context, result *execute.Result) (json.RawMessage, *protocol.Outcome)
	done    func()
	// again, nil for most jobs, is the second execution after a kill for memory.
	again *execute.Again
	// unprepared is set on a refused job whose files failed on the host.
	unprepared *model.Unprepared
}

// timeoutPanic watches a log for the panic of Go's own test timer, anywhere in it: a test that
// printed without a newline and then hung leaves the panic within a line.
type timeoutPanic struct {
	matched int
	seen    bool
}

// timeoutPanicStart holds its first letter once, so a mismatch begins anew at the letter it met.
const timeoutPanicStart = "panic: test timed out after "

func (p *timeoutPanic) read(log []byte) {
	for _, character := range log {
		if p.seen {
			return
		}
		if character != timeoutPanicStart[p.matched] {
			p.matched = 0
		}
		if character == timeoutPanicStart[p.matched] {
			p.matched++
		}
		p.seen = p.matched == len(timeoutPanicStart)
	}
}

// judged is the execution's outcome, timed out where the job's own timer ran out first (B132): a
// unit's binary ends itself at its -test.timeout, red with exit status 2 and Go's panic in its
// log. Any other red is its tests', however long it took.
func (j job) judged(result execute.Result) model.Outcome {
	outcome := result.Outcome
	if j.panicked == nil || !j.panicked.seen || outcome.Verdict != model.VerdictRed || outcome.TimedOut || outcome.ExitCode == nil || *outcome.ExitCode != 2 {
		return outcome
	}
	timedOut := model.TimedOut(j.own)
	timedOut.ExitCode = outcome.ExitCode
	return timedOut
}

// jobOf is the job of an assignment by its kind (B123, B130): a command's recipe, a build's
// `builder units build` with its plan, a unit's test binary of its build; an error is the outcome
// the assignment ends with before anything runs.
// A unit's binary is brought to the host first, within ctx.
func (e *executions) jobOf(ctx context.Context, assign protocol.Assign) (job, *protocol.Outcome) {
	switch assign.Kind {
	case protocol.KindBuild:
		return e.buildJob(assign)
	case protocol.KindUnit:
		return e.unitJob(ctx, assign)
	}
	return e.withPartFiles(ctx, assign, job{
		command: assign.Command, environment: jobEnvironment(assign), timeout: time.Duration(assign.Timeout) * time.Second,
		results: func(context.Context, *execute.Result) (json.RawMessage, *protocol.Outcome) { return nil, nil }, done: func() {},
	})
}

// architectureOf refuses a unit run's Go environment that names another architecture than the
// agent's own: what was keyed is what runs (B120, B130).
func (e *executions) architectureOf(kind string, environment model.GoEnvironment) *protocol.Outcome {
	if environment.GoArch == e.architecture.GoArch {
		return nil
	}
	return &protocol.Outcome{
		Verdict: string(model.VerdictErrored),
		Summary: fmt.Sprintf("the %s names GOARCH %s, the agent runs %s", kind, environment.GoArch, e.architecture.GoArch),
	}
}

// The compiles of a build that run side by side (B120): at most maximumCompileWorkers, a go command
// linking one test binary on one processor, and buildCompileMemory of the sandbox's memory for
// each, twice the peak of linking builder's largest test binary with the race detector.
const (
	maximumCompileWorkers = 4
	buildCompileMemory    = 1536 << 20
)

// compileWorkers is how many compiles a build in a sandbox of limits runs at once: one for every
// two processors, no more than the memory beside its tmpfs holds, which counts into it.
func compileWorkers(limits execute.Limits) int {
	workers := min(maximumCompileWorkers, int(limits.CPUs/2))
	if limits.Memory > 0 {
		workers = int(min(int64(workers), (limits.Memory-limits.Tmpfs)/buildCompileMemory))
	}
	return max(1, workers)
}

// buildCommand is the job of a build that runs workers compiles at once.
func buildCommand(workers int) []string {
	command := []string{"/opt/builder/builder", "units", "build"}
	if workers > 1 {
		command = append(command, units.WorkersFlag+strconv.Itoa(workers))
	}
	return command
}

// buildJob is a build's job (B120): the agent's own binary's `units build`, the plan as its input,
// the run's Go environment; after it, the agent gives its binaries to the server and answers its
// results.
func (e *executions) buildJob(assign protocol.Assign) (job, *protocol.Outcome) {
	build := assign.Build
	if refused := e.architectureOf("build", build.Environment); refused != nil {
		return job{}, refused
	}
	plan, err := e.executor.WritePlan(assign.Assignment, build.Plan)
	if err != nil {
		return job{unprepared: &model.Unprepared{Stage: model.PreparationDirectory}},
			&protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the build's plan could not be written"}
	}
	// no more than there is to compile: one candidate is never compiled beside another
	workers := min(compileWorkers(e.limits), max(1, len(build.Plan.Candidates)))
	var again *execute.Again
	if workers > 1 { // side by side they may take more memory than one after the other
		again = &execute.Again{
			Command: buildCommand(1), Note: fmt.Sprintf("[builder] killed for memory with %d compiles side by side, building again one at a time\n", workers),
		}
	}
	return job{
		again: again, command: buildCommand(workers), environment: model.UnitJobVariables(assign.Run, assign.Assignment, build.Environment),
		timeout: time.Duration(assign.Timeout) * time.Second, inputs: []execute.Input{{Name: units.PlanName, Path: plan}},
		results: func(ctx context.Context, result *execute.Result) (json.RawMessage, *protocol.Outcome) {
			return e.buildResults(ctx, assign.Assignment, build.Plan.Candidates, result)
		},
		done: func() { _ = e.executor.RemovePlan(assign.Assignment) }, // what is left is the next start's (RemoveOrphanLogs)
	}, nil
}

// buildResults keeps a build's binaries, gives them to the server and answers its results (B120,
// B123, B143): a build that answered has them stored, so its units run wherever they are sent. Outputs past their
// bytes are the build's errored "the build's outputs exceed <n> GiB"; others the job made unreadable
// or past their bounds leave it without a report, so its candidates did not report; the agent's own
// faults are errored.
func (e *executions) buildResults(
	ctx context.Context, build uuid.UUID, candidates []string, result *execute.Result,
) (json.RawMessage, *protocol.Outcome) {
	if result.Outputs != "" { // also a build that did not run to its end: then its times matter most
		steps := execute.ReadBuildSteps(result.Outputs)
		result.Stages.List, result.Stages.Compile = steps.List, steps.Compile
	}
	if result.Outcome.ExitCode == nil || result.Outputs == "" {
		return nil, nil // it never ran to its end: no results, the outcome says why
	}
	began := time.Now()
	kept, err := e.executor.KeepBuild(ctx, build, result.Outputs, e.buildOutputsBytes)
	took := time.Since(began)
	result.Stages.Keep = &took
	switch {
	case errors.Is(err, execute.ErrOutputsTooLarge):
		return nil, &protocol.Outcome{
			Verdict: string(model.VerdictErrored), Summary: "the build's outputs exceed " + sizeOf(e.buildOutputsBytes),
		}
	case errors.Is(err, execute.ErrOutputsTooMany), errors.Is(err, execute.ErrOutputsTooDeep), errors.Is(err, execute.ErrOutputsPathTooLong),
		errors.Is(err, execute.ErrOutputsUnreadable):
		kept = units.BuildResults{Report: json.RawMessage("null"), Binaries: []units.BuiltBinary{}, Logs: []units.CompileLog{}}
	case err != nil:
		return nil, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the build's outputs could not be kept"}
	}
	// a build reports a compile that met a full disk as the tree's own failure and ends 0, so the
	// exit status says nothing of it (B179)
	if result.OutOfRoom != "" && lacksACandidate(kept.Report, candidates) {
		return nil, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: result.OutOfRoom}
	}
	began = time.Now()
	fault, err := e.giveBinaries(ctx, build, kept.Binaries)
	uploaded := time.Since(began)
	result.Stages.Upload = &uploaded
	if err != nil {
		wideevent.FromContext(ctx).Err("binaries.give_error", err)
		return nil, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the build's test binaries could not be stored: " + fault}
	}
	encoded, err := units.EncodeBuildResults(kept) // the later compile logs as their notice until they fit the frame
	if err != nil {
		return nil, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the build's results exceed the frame's bound"}
	}
	return encoded, nil
}

// lacksACandidate says whether the leader would read a unit of the build as `red`: a candidate
// reported as failed, or not reported.
func lacksACandidate(report json.RawMessage, candidates []string) bool {
	var entries []units.ReportEntry
	if json.Unmarshal(report, &entries) != nil {
		return len(candidates) > 0
	}
	reported := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if entry.State == units.StateFailed {
			return true
		}
		reported[entry.Directory] = true
	}
	return slices.ContainsFunc(candidates, func(candidate string) bool { return !reported[candidate] })
}

// giveBinaries stores every binary of the build on the server, within the preparation's budget; a
// failure is answered with its name for the summary too.
func (e *executions) giveBinaries(ctx context.Context, build uuid.UUID, binaries []units.BuiltBinary) (string, error) {
	bounded, cancel := context.WithTimeout(ctx, preparationBudget)
	defer cancel()
	for _, binary := range binaries {
		path, err := e.executor.BuildBinary(build, binary.Index)
		var stored string
		if err == nil {
			stored, err = e.binaries.Give(bounded, build, "binaries/"+units.BinaryName(binary.Index), path)
		}
		if err == nil && stored != binary.SHA256 {
			err = fmt.Errorf("%w: %s", execute.ErrInputChanged, units.BinaryName(binary.Index))
		}
		if err != nil {
			return transferFault(bounded, err), err
		}
	}
	return "", nil
}

// transferFault names why a test binary did not move between the agent and the server, never by a
// path of the agent's host. ctx is the transfer's caller's: its end comes first, since a transfer it
// cut reads like an unreachable server.
func transferFault(ctx context.Context, err error) string {
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return "the transfer ran out of its time"
	case ctx.Err() != nil:
		return "the run was stopped"
	case errors.Is(err, hostshare.ErrNoFile):
		return "the server has no such file of the run"
	case errors.Is(err, hostshare.ErrFileTooLarge):
		return "over the server's bound for a run's files"
	case errors.Is(err, hostshare.ErrNoServerRoom):
		return "the server has no room for them"
	case errors.Is(err, hostshare.ErrFileMismatch):
		return "the bytes did not arrive as sent"
	case errors.Is(err, hostshare.ErrUnavailable):
		return "the server could not be reached"
	default:
		return "the agent could not move them"
	}
}

// unitJob is a unit's job (B123): its build's test binary, from the host or the server, checked against the sha256 its build's
// agent took, run in its package's directory with its flags and the fixed ones; its stream read as
// it comes.
func (e *executions) unitJob(ctx context.Context, assign protocol.Assign) (job, *protocol.Outcome) {
	unit := assign.Unit
	if refused := e.architectureOf("unit", unit.Environment); refused != nil {
		return job{}, refused
	}
	name := units.BinaryName(unit.Binary.Index)
	binary, release, err := e.binaries.Take(ctx, assign.Assignment, unit.Binary.SHA256)
	if err != nil {
		wideevent.FromContext(ctx).Err("binaries.take_error", err)
		return job{unprepared: unfetched(ctx, err)}, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the unit's test binary " + name + " could not be fetched: " + transferFault(ctx, err)}
	}
	command := append([]string{units.InputsDirectory + "/" + name}, unitFlags...)
	command = append(command, "-test.timeout="+strconv.FormatInt(unit.TimeoutSeconds, 10)+"s")
	for _, flag := range unit.Flags {
		command = append(command, runFlags[flag])
	}
	directory := unit.Directory
	if directory == "." {
		directory = "" // the workspace itself
	}
	reading, writing := io.Pipe()
	text, panicked := &units.Text{}, &timeoutPanic{}
	streamed := make(chan *units.Stream, 1)
	go func() {
		read, _ := units.ReadStream(reading) // an unreadable stream is an incomplete one
		_, _ = io.Copy(io.Discard, reading)  // the rest after a cut, so the output never waits
		streamed <- read
	}()
	return job{
		command: command, environment: model.UnitJobVariables(assign.Run, assign.Assignment, unit.Environment), directory: directory,
		timeout: time.Duration(unit.TimeoutSeconds)*time.Second + unitTimeoutGrace, own: time.Duration(unit.TimeoutSeconds) * time.Second, panicked: panicked, inputs: []execute.Input{{Name: name, Path: binary, SHA256: unit.Binary.SHA256}}, // hashed once placed
		output: func(data []byte) []byte {
			_, _ = writing.Write(data)
			log := text.Convert(data) // the log is Go's plain test text, the stream the evidence's
			panicked.read(log)
			return log
		},
		results: func(ctx context.Context, result *execute.Result) (json.RawMessage, *protocol.Outcome) {
			_ = writing.Close()
			return unitResults(ctx, *result, <-streamed)
		},
		done: func() {
			_ = writing.Close()
			release()
		},
	}, nil
}

// unitResults are a unit's results (B123): its exit status, its stream's evidence with it and its
// input log, none past its bound with the notice. A unit that never exited has none.
func unitResults(ctx context.Context, result execute.Result, stream *units.Stream) (json.RawMessage, *protocol.Outcome) {
	if result.Outcome.ExitCode == nil || result.Outputs == "" {
		return nil, nil
	}
	exitStatus := *result.Outcome.ExitCode
	evidence := units.Evidence{Outcome: units.OutcomeRed, Reason: "the stream could not be read"}
	if exitStatus == 0 {
		evidence.Outcome = units.OutcomeGreen
	}
	if stream != nil {
		evidence = stream.Evidence(exitStatus)
	}
	copied, err := os.MkdirTemp(filepath.Dir(result.Outputs), "copied-")
	if err != nil {
		return nil, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the unit's outputs could not be read"}
	}
	defer func() { _ = os.RemoveAll(copied) }() // the agent's own copy
	log, notice, err := execute.ReadInputLog(ctx, result.Outputs, filepath.Join(copied, "outputs"))
	if err != nil {
		return nil, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the unit's outputs could not be read"}
	}
	// the tests' detail summarised until the results fit the frame, the failed tests first (B123)
	encoded, err := units.EncodeUnitRunResults(units.UnitRunResults{ExitStatus: exitStatus, Evidence: evidence, InputLog: log, Notice: notice})
	if err != nil {
		return nil, &protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: "the unit's results could not be written"}
	}
	return encoded, nil
}

// sizeOf names a bound of bytes as its setting does, in GiB, or in bytes where it is none.
func sizeOf(bytes int64) string {
	if bytes%(1<<30) == 0 {
		return fmt.Sprintf("%d GiB", bytes>>30)
	}
	return fmt.Sprintf("%d bytes", bytes)
}
