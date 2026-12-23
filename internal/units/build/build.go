// Package build is `builder units build`, the job of a run's build (design B120): it reads the
// leader's plan, lists its candidates with the image's own Go toolchain under the frozen
// environment, compiles every package the listing selects once (a test binary for a package with
// tests, nothing written for one without) and writes one report entry per candidate. It runs only
// the toolchain, never code of the tree: `go list`, `go build` and `go test -c` execute nothing of
// it. It needs no agent: the paths are its options.
package build

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// Options are where a build reads and writes: Workspace the tree's checkout (/workspace), Plan the
// leader's plan (/opt/builder/inputs/plan.json), Outputs the directory the agent reads after the
// job exited (/opt/builder/outputs), Go the toolchain's go command, Environment the job's
// environment (the sandbox's fixed one and the job frame's), which the frozen settings override.
type Options struct {
	Workspace   string
	Plan        string
	Outputs     string
	Go          string
	Environment []string
	// Log takes a line for each of the build's steps with its time, the job's log.
	Log io.Writer
	// Workers is how many candidates are compiled at once, one after the other below 2.
	Workers int
}

// waitDelay bounds how long a stopped toolchain's output may stay open after its process ended.
const waitDelay = 5 * time.Second

// Run builds the plan's candidates, writes their report and the times of its steps. An error is the build's own failure
// (no plan, no toolchain, a full disk): its candidates are then unreported, which the leader reads
// as "the build did not report", never as compiled.
func Run(ctx context.Context, options Options) error {
	plan, err := readPlan(options.Plan)
	if err != nil {
		return err
	}
	build := &job{options: options, environment: Environment(options.Environment), flags: flags(plan)}
	began := time.Now()
	listed, err := build.list(ctx, plan.Candidates)
	if err != nil {
		return err
	}
	var steps units.BuildSteps
	steps.List = since(began)
	build.say("list: %d candidates in %s", len(plan.Candidates), seconds(*steps.List))
	build.keep(steps)
	began = time.Now()
	report, err := build.compileAll(ctx, plan.Candidates, listed, max(1, options.Workers), func() {
		steps.Compile = since(began)
		build.keep(steps)
	})
	if err != nil { // stopped: the compiles it cut are no failures of the tree, so no report
		steps.Compile = since(began) // up to the stop, the cut compile's time with it
		build.keep(steps)
		return err
	}
	steps.Compile = since(began)
	build.say("compiled in %s", seconds(*steps.Compile))
	encoded, err := json.Marshal(report)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(options.Outputs, units.ReportName), encoded, 0o644); err != nil { //nolint:gosec // G306: the agent reads it
		return err
	}
	build.keep(steps)
	return nil
}

func (j *job) say(format string, arguments ...any) {
	if j.options.Log != nil {
		_, _ = fmt.Fprintf(j.options.Log, "build: "+format+"\n", arguments...) // a log that cannot be written fails no build
	}
}

func seconds(duration time.Duration) string { return duration.Round(100 * time.Millisecond).String() }

// job is one build: its options, its frozen environment and its flags, and go list's failure
// where it listed only some candidates.
type job struct {
	options     Options
	environment []string
	flags       []string
	listFailure string
}

// Environment is the job's environment with B120's frozen settings over it. The target's settings
// (GOOS, GOARCH, the level, CGO_ENABLED) are the job frame's as the agent gives them, the run's Go
// environment with every unset one set empty (model.GoEnvironment.JobVariables), which the runner
// puts over the image's own (B87, B130): what the leader keyed is what the build runs with.
func Environment(job []string) []string {
	frozen := model.FrozenGoSettings()
	environment := make([]string, 0, len(job)+len(frozen))
	for _, variable := range job {
		name, _, _ := strings.Cut(variable, "=")
		if !slices.ContainsFunc(frozen, func(setting string) bool { return strings.HasPrefix(setting, name+"=") }) {
			environment = append(environment, variable)
		}
	}
	return append(environment, frozen...)
}

func readPlan(path string) (units.Plan, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the build's own input
	if err != nil {
		return units.Plan{}, fmt.Errorf("read the plan: %w", err)
	}
	var plan units.Plan
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return units.Plan{}, fmt.Errorf("read the plan: %w", err)
	}
	return plan, plan.Validate()
}

// listedPackage is what the build takes of `go list -json`.
type listedPackage struct {
	ImportPath   string
	TestGoFiles  []string
	XTestGoFiles []string
	Match        []string // the command line's patterns that selected it (patternOf)
	Error        *struct{ Err string }
}

// flags are the build's flags for the listing and every compile: the recipe's tags and -race.
func flags(plan units.Plan) []string {
	var arguments []string
	if plan.Race {
		arguments = append(arguments, "-race")
	}
	if len(plan.Tags) > 0 {
		arguments = append(arguments, "-tags="+strings.Join(plan.Tags, ","))
	}
	return arguments
}

// list lists every candidate once with `go list -e -json` and answers its package by candidate,
// by the pattern that selected it: a package go list cannot load (a directory name that is no
// valid import path) has no Dir, only its error. Where go list fails after some output, its
// standard error is kept for the candidates it did not list.
func (j *job) list(ctx context.Context, candidates []string) (map[string]*listedPackage, error) {
	arguments := append([]string{"list", "-e", "-json", "-buildvcs=false"}, j.flags...) // a command's listing runs git without it
	byPattern := make(map[string]string, len(candidates))
	for _, candidate := range candidates {
		arguments = append(arguments, patternOf(candidate))
		byPattern[patternOf(candidate)] = candidate
	}
	command := j.goCommand(ctx, arguments)
	var standardError bytes.Buffer
	command.Stderr = &standardError
	output, err := command.Output()
	err = exited(err)
	if err != nil && len(output) == 0 {
		return nil, fmt.Errorf("go list: %w: %s", err, strings.TrimSpace(standardError.String()))
	}
	if err != nil {
		j.listFailure = fmt.Sprintf("go list: %v: %s", err, strings.TrimSpace(standardError.String()))
	}
	listed := map[string]*listedPackage{}
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var listedOne listedPackage
		if err := decoder.Decode(&listedOne); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return nil, fmt.Errorf("go list's output: %w", err)
		}
		for _, pattern := range listedOne.Match {
			if candidate, ok := byPattern[pattern]; ok {
				listed[candidate] = &listedOne
			}
		}
	}
	return listed, nil
}

// patternOf is a candidate's pattern on go's command line: its directory relative to the
// workspace, "." for the root.
func patternOf(candidate string) string {
	if candidate == "." {
		return "."
	}
	return "./" + candidate
}

// goCommand is one run of the toolchain in the workspace.
func (j *job) goCommand(ctx context.Context, arguments []string) *exec.Cmd {
	command := exec.CommandContext(ctx, j.options.Go, arguments...) //nolint:gosec // G204: the toolchain, with the plan's directories
	command.Dir, command.Env = j.options.Workspace, j.environment
	command.WaitDelay = waitDelay // a stopped toolchain's children never hold its output open
	return command
}

// keep writes the steps' times so far, best effort: a figure fails no build. It is written after
// every step, so that a build stopped or killed leaves what it measured.
func (j *job) keep(steps units.BuildSteps) {
	if encoded, err := json.Marshal(steps); err == nil {
		_ = os.WriteFile(filepath.Join(j.options.Outputs, units.StepsName), encoded, 0o644) //nolint:gosec // G306: the agent reads it
	}
}

func since(began time.Time) *time.Duration {
	took := time.Since(began)
	return &took
}

// compileAll compiles every candidate, atOnce side by side, and answers their entries. Each is said
// and told to done in the candidates' order, as soon as all before it are done, so the log reads the
// same however they finish. With more than one at once a failed compile may be its neighbours'
// doing (memory, the room on /tmp, processes), whatever it says: it is done again alone at the end,
// and the second result and log count. A stopped build answers ctx's error, the compiles it cut
// unsaid; the go command of each is killed, what go started goes with the sandbox.
func (j *job) compileAll(ctx context.Context, candidates []string, listed map[string]*listedPackage, atOnce int, done func()) ([]units.ReportEntry, error) {
	report, took := make([]units.ReportEntry, len(candidates)), make([]time.Duration, len(candidates))
	one := func(index int) {
		began := time.Now()
		report[index] = j.compile(ctx, index, candidates[index], listed[candidates[index]])
		took[index] = time.Since(began)
	}
	ready := make([]chan struct{}, len(candidates))
	next := make(chan int, len(candidates))
	for index := range candidates {
		ready[index] = make(chan struct{})
		next <- index
	}
	close(next)
	var working sync.WaitGroup
	defer working.Wait()
	atOnce = min(atOnce, len(candidates)) // one candidate alone has no neighbour to blame
	for range atOnce {
		working.Go(func() {
			for index := range next {
				one(index)
				close(ready[index])
			}
		})
	}
	tell := func(index int, note string) {
		j.say("%s %s: %s%s", report[index].State, candidates[index], seconds(took[index]), note)
		done()
	}
	failedBeside := func(index int) bool { return atOnce > 1 && report[index].State == units.StateFailed }
	told := 0 // the candidates before it are said: none of them is to be done again
	for ; told < len(candidates); told++ {
		<-ready[told]
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if failedBeside(told) {
			break
		}
		tell(told, "")
	}
	working.Wait()
	for index := told; index < len(candidates); index++ {
		note := ""
		if failedBeside(index) {
			one(index)
			note = ", compiled again alone"
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tell(index, note)
	}
	return report, nil
}

// compile compiles one candidate and answers its entry, writing its compiler output to its log.
func (j *job) compile(ctx context.Context, index int, candidate string, listed *listedPackage) units.ReportEntry {
	entry := units.ReportEntry{Directory: candidate, State: units.StateFailed}
	log := filepath.Join(j.options.Outputs, units.LogName(index))
	if listed == nil {
		_ = os.WriteFile(log, []byte(strings.TrimSpace("go list did not list "+candidate+"\n"+j.listFailure)+"\n"), 0o644) //nolint:gosec // G306: the agent reads it
		return entry
	}
	entry.ImportPath = listed.ImportPath
	if listed.Error != nil {
		if excluded(listed) {
			entry.State = units.StateExcluded
		}
		_ = os.WriteFile(log, []byte(listed.Error.Err+"\n"), 0o644) //nolint:gosec // G306: the agent reads it
		return entry
	}
	entry.Tests = len(listed.TestGoFiles)+len(listed.XTestGoFiles) > 0
	var arguments []string
	if entry.Tests {
		arguments = append([]string{"test", "-c", "-buildvcs=false", "-o", filepath.Join(j.options.Outputs, units.BinaryName(index))}, j.flags...)
	} else { // nothing written: none of the checkout's files overwritten
		arguments = append([]string{"build", "-buildvcs=false", "-o", os.DevNull}, j.flags...)
	}
	arguments = append(arguments, patternOf(candidate))
	output, err := j.goCommand(ctx, arguments).CombinedOutput()
	_ = os.WriteFile(log, output, 0o644) //nolint:gosec // G306: the agent reads it
	if exited(err) != nil {
		return entry
	}
	entry.State = units.StateCompiled
	if entry.Tests {
		binary := index
		entry.Binary = &binary
	}
	return entry
}

// exited is a toolchain command's end: a command that exited 0 and only left a child holding its
// output past the wait's delay (the sandbox's cache program, B96) succeeded.
func exited(err error) error {
	if errors.Is(err, exec.ErrWaitDelay) {
		return nil
	}
	return err
}

// excluded says whether go list found no file of the directory that matches the constraints.
func excluded(listed *listedPackage) bool {
	return strings.Contains(listed.Error.Err, "build constraints exclude all Go files")
}
