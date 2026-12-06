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
	"time"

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
}

// frozen is B120's frozen environment, set over the job's for the listing and every compile:
// no user go env file, no other toolchain, no flags, no workspace file, the toolchain's own
// experiments.
var frozen = []string{"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOWORK=off", "GOEXPERIMENT="}

// unset are the settings the build removes from the job's environment, an image's ENV among it, so
// the toolchain takes its own default (B120): the target system and architecture and its level,
// which the agent's job frame names from its hello once the run's architecture is the agent's, and
// cgo, unless the server's UNIT_CGO_ENABLED names it.
var unset = []string{"GOOS", "GOARCH", "GOAMD64", "GOARM64", "CGO_ENABLED"}

// waitDelay bounds how long a stopped toolchain's output may stay open after its process ended.
const waitDelay = 5 * time.Second

// cgoSetting is the server's optional override of cgo for every unit build (B120); unset, the
// toolchain decides per image.
const cgoSetting = "UNIT_CGO_ENABLED"

// Run builds the plan's candidates and writes their report. An error is the build's own failure
// (no plan, no toolchain, a full disk): its candidates are then unreported, which the leader reads
// as "the build did not report", never as compiled.
func Run(ctx context.Context, options Options) error {
	plan, err := readPlan(options.Plan)
	if err != nil {
		return err
	}
	build := &job{options: options, environment: Environment(options.Environment), flags: flags(plan)}
	listed, err := build.list(ctx, plan.Candidates)
	if err != nil {
		return err
	}
	report := make([]units.ReportEntry, len(plan.Candidates))
	for index, candidate := range plan.Candidates {
		report[index] = build.compile(ctx, index, candidate, listed[candidate])
	}
	if err := ctx.Err(); err != nil {
		return err // stopped: the compiles it cut are no failures of the tree, so no report
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(options.Outputs, units.ReportName), encoded, 0o644) //nolint:gosec // G306: the agent reads it
}

// job is one build: its options, its frozen environment and its flags, and go list's failure
// where it listed only some candidates.
type job struct {
	options     Options
	environment []string
	flags       []string
	listFailure string
}

// Environment is the job's environment with B120's frozen settings over it and the unset ones
// removed: CGO_ENABLED is set only where UNIT_CGO_ENABLED names it, else the toolchain decides
// whether the image has a C compiler.
func Environment(job []string) []string {
	cgo := ""
	environment := make([]string, 0, len(job)+len(frozen)+1)
	for _, variable := range job {
		name, value, _ := strings.Cut(variable, "=")
		switch {
		case name == cgoSetting:
			cgo = value
		case slices.Contains(unset, name) || slices.ContainsFunc(frozen, func(setting string) bool { return strings.HasPrefix(setting, name+"=") }):
		default:
			environment = append(environment, variable)
		}
	}
	environment = append(environment, frozen...)
	if cgo != "" {
		environment = append(environment, "CGO_ENABLED="+cgo)
	}
	return environment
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
	Dir          string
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
		if len(listedOne.Match) == 0 && listedOne.Dir != "" {
			if relative, err := filepath.Rel(j.options.Workspace, listedOne.Dir); err == nil {
				listed[filepath.ToSlash(relative)] = &listedOne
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

// goCommand is one run of the toolchain in the workspace. PWD names the workspace as given, so the
// directories `go list` answers are below it even where a link leads to it (exec keeps the last
// of two values).
func (j *job) goCommand(ctx context.Context, arguments []string) *exec.Cmd {
	command := exec.CommandContext(ctx, j.options.Go, arguments...) //nolint:gosec // G204: the toolchain, with the plan's directories
	command.Dir, command.Env = j.options.Workspace, append(slices.Clip(j.environment), "PWD="+j.options.Workspace)
	command.WaitDelay = waitDelay // a stopped toolchain's children never hold its output open
	return command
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
	if err != nil {
		return entry
	}
	entry.State = units.StateCompiled
	if entry.Tests {
		binary := index
		entry.Binary = &binary
	}
	return entry
}

// excluded says whether go list found no file of the directory that matches the constraints.
func excluded(listed *listedPackage) bool {
	return strings.Contains(listed.Error.Err, "build constraints exclude all Go files")
}
