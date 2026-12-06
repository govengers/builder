package build_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
	"github.com/govengers/builder/internal/units/build"
)

const fixtureModule = "example.com/fixture"

// The fixture's go.mod names a toolchain that does not exist: under GOTOOLCHAIN=local it is never
// fetched (B120), and the job's own GOTOOLCHAIN, GOFLAGS and GOWORK, each of which would break the
// build, are overridden.
var fixture = map[string]string{
	"go.mod":                  "module " + fixtureModule + "\n\ngo 1.21\n\ntoolchain go1.999.0\n",
	"root.go":                 "package fixture\n\nfunc Root() int { return 1 }\n",
	"root_test.go":            "package fixture\n\nimport \"testing\"\n\nfunc TestRoot(t *testing.T) { _ = Root() }\n",
	"broken/broken.go":        "package broken\n\nvar Broken int = \"text\"\n",
	"tagged/tagged.go":        "package tagged\n",
	"tagged/tagged_test.go":   "//go:build integration\n\npackage tagged\n\nimport \"testing\"\n\nfunc TestTagged(t *testing.T) {}\n",
	"excluded/excluded.go":    "//go:build never\n\npackage excluded\n",
	"external/external.go":    "package external\n",
	"external/use_test.go":    "package external_test\n\nimport \"testing\"\n\nfunc TestUse(t *testing.T) {}\n",
	"racefree/racefree.go":    "package racefree\n",
	"racefree/plain_test.go":  "//go:build !race\n\npackage racefree\n\nimport \"testing\"\n\nfunc TestPlain(t *testing.T) {}\n",
	"racefree/broken_race.go": "//go:build race\n\npackage racefree\n\nvar Broken int = \"under -race only\"\n",
	"cmd/tool/main.go":        "package main\n\nfunc main() {}\n",
	"integration/ok.go":       "package integration\n",
	"integration/broken.go":   "//go:build integration\n\npackage integration\n\nvar Broken int = \"under the tag only\"\n",
	"sp ace/space.go":         "package space\n",
}

func writeFixture(t *testing.T) string {
	t.Helper()
	workspace := t.TempDir()
	for name, content := range fixture {
		require.NoError(t, os.MkdirAll(filepath.Join(workspace, filepath.Dir(name)), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(workspace, name), []byte(content), 0o600))
	}
	return workspace
}

// jobEnvironment is the test's environment with settings the frozen environment must override.
func jobEnvironment(t *testing.T) []string {
	t.Helper()
	return append(os.Environ(), "GOTOOLCHAIN=go1.999.0", "GOFLAGS=-mod=nonsense", "GOPROXY=off",
		"GOWORK="+filepath.Join(t.TempDir(), "missing.work"), "GOEXPERIMENT=nonsense")
}

type built struct {
	workspace, outputs string
	report             []units.ReportEntry
	raw                []byte
}

func runBuild(t *testing.T, plan units.Plan) built {
	t.Helper()
	workspace := writeFixture(t)
	inputs, outputs := t.TempDir(), t.TempDir()
	encoded, err := json.Marshal(plan)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(inputs, units.PlanName), encoded, 0o600))
	before := treeState(t, workspace)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	require.NoError(t, build.Run(ctx, build.Options{
		Workspace: workspace, Plan: filepath.Join(inputs, units.PlanName), Outputs: outputs, Go: "go",
		Environment: jobEnvironment(t),
	}))
	require.Equal(t, before, treeState(t, workspace), "nothing written into the checkout")
	raw, err := os.ReadFile(filepath.Join(outputs, units.ReportName)) //nolint:gosec // G304: below the test's temporary directory
	require.NoError(t, err)
	var report []units.ReportEntry
	require.NoError(t, json.Unmarshal(raw, &report))
	return built{workspace: workspace, outputs: outputs, report: report, raw: raw}
}

// treeState is every path of a tree with its size, mode and modification time.
func treeState(t *testing.T, root string) map[string]string {
	t.Helper()
	state := map[string]string{}
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		state[path] = fmt.Sprint(info.Mode(), info.ModTime(), info.Size())
		return nil
	}))
	return state
}

func binary(index int) *int { return &index }

// The build reports exactly one entry per candidate, in the plan's order: a package with tests
// compiled to its test binary, one without tests that does not compile failed with the compiler's
// output in its log, one whose tests are all tagged out compiled and no unit, one whose files are
// all excluded excluded, an external test package's tests counted. The leader's check takes every
// entry.
func TestTheBuildReportsEveryCandidateOnce(t *testing.T) {
	t.Parallel()
	plan := units.Plan{Patterns: []string{"./..."}, Candidates: []string{".", "broken", "tagged", "excluded", "external", "cmd/tool", "integration", "sp ace"}}
	result := runBuild(t, plan)

	require.Equal(t, []units.ReportEntry{
		{Directory: ".", ImportPath: fixtureModule, State: units.StateCompiled, Tests: true, Binary: binary(0)},
		{Directory: "broken", ImportPath: fixtureModule + "/broken", State: units.StateFailed},
		{Directory: "tagged", ImportPath: fixtureModule + "/tagged", State: units.StateCompiled},
		{Directory: "excluded", ImportPath: fixtureModule + "/excluded", State: units.StateExcluded},
		{Directory: "external", ImportPath: fixtureModule + "/external", State: units.StateCompiled, Tests: true, Binary: binary(4)},
		{Directory: "cmd/tool", ImportPath: fixtureModule + "/cmd/tool", State: units.StateCompiled},       // a command compiled to /dev/null, never into the checkout
		{Directory: "integration", ImportPath: fixtureModule + "/integration", State: units.StateCompiled}, // its broken file is the tag's only
		{Directory: "sp ace", ImportPath: fixtureModule + "/sp ace", State: units.StateFailed},             // no valid import path: go list's error is its log
	}, result.report)
	for _, index := range []int{0, 4} {
		info, err := os.Stat(filepath.Join(result.outputs, units.BinaryName(index)))
		require.NoError(t, err)
		require.NotZero(t, info.Mode()&0o100, "a test binary")
	}
	for _, index := range []int{1, 2, 3, 5, 6, 7} {
		require.NoFileExists(t, filepath.Join(result.outputs, units.BinaryName(index)))
	}
	log, err := os.ReadFile(filepath.Join(result.outputs, units.LogName(7)))
	require.NoError(t, err)
	require.Contains(t, string(log), "malformed import path")
	log, err = os.ReadFile(filepath.Join(result.outputs, units.LogName(1)))
	require.NoError(t, err)
	require.Contains(t, string(log), "cannot use \"text\"")
	log, err = os.ReadFile(filepath.Join(result.outputs, units.LogName(3)))
	require.NoError(t, err)
	require.Contains(t, string(log), "build constraints exclude all Go files")

	checked := units.Check(plan, fixtureModule, result.raw, map[int]bool{0: true, 4: true})
	for position, one := range checked {
		require.Empty(t, one.Notice, plan.Candidates[position])
		require.Equal(t, result.report[position], *one.Entry)
	}
}

// The recipe's tags and -race reach the compile of a package without tests as well: a file that
// breaks it only under them makes it failed (B6 counts it).
func TestTheFlagsReachAPackageWithoutTests(t *testing.T) {
	t.Parallel()
	result := runBuild(t, units.Plan{Patterns: []string{"./integration"}, Tags: []string{"integration"}, Candidates: []string{"integration"}})
	require.Equal(t, units.StateFailed, result.report[0].State)
	log, err := os.ReadFile(filepath.Join(result.outputs, units.LogName(0)))
	require.NoError(t, err)
	require.Contains(t, string(log), "under the tag only")
}

// The recipe's tags reach the listing and the compile: the tagged-out tests count again.
func TestTheRecipesTagsSelectFiles(t *testing.T) {
	t.Parallel()
	result := runBuild(t, units.Plan{Patterns: []string{"./tagged"}, Tags: []string{"integration"}, Candidates: []string{"tagged"}})
	require.Equal(t, []units.ReportEntry{
		{Directory: "tagged", ImportPath: fixtureModule + "/tagged", State: units.StateCompiled, Tests: true, Binary: binary(0)},
	}, result.report)
	require.FileExists(t, filepath.Join(result.outputs, units.BinaryName(0)))
}

// Under -race the build tag race holds: a package whose only test is `//go:build !race` has no
// tests there, and its `//go:build race` file is compiled, here a broken one. -race needs cgo,
// which the toolchain decides per host (B120).
func TestATestTaggedNotRaceIsNoUnitUnderRace(t *testing.T) {
	t.Parallel()
	cgo, err := exec.CommandContext(context.Background(), "go", "env", "CGO_ENABLED").Output()
	require.NoError(t, err)
	if strings.TrimSpace(string(cgo)) != "1" {
		t.Skip("-race needs cgo, which this toolchain has off")
	}
	result := runBuild(t, units.Plan{Patterns: []string{"./racefree"}, Race: true, Candidates: []string{"racefree"}})
	require.Equal(t, []units.ReportEntry{
		{Directory: "racefree", ImportPath: fixtureModule + "/racefree", State: units.StateFailed},
	}, result.report, "no tests under -race, and its race-only file breaks the compile")
	log, err := os.ReadFile(filepath.Join(result.outputs, units.LogName(0)))
	require.NoError(t, err)
	require.Contains(t, string(log), "under -race only")
	require.NoFileExists(t, filepath.Join(result.outputs, units.BinaryName(0)))
}

// A plan the build cannot read writes no report: its candidates are then the leader's "the build
// did not report".
func TestAMalformedPlanWritesNoReport(t *testing.T) {
	t.Parallel()
	for name, plan := range map[string]string{
		"not JSON":        "{",
		"unknown field":   `{"patterns":["./..."],"candidates":["."],"extra":1}`,
		"no candidates":   `{"patterns":["./..."],"candidates":[]}`,
		"unclean":         `{"patterns":["./..."],"candidates":["./a"]}`,
		"outside":         `{"patterns":["./..."],"candidates":["../a"]}`,
		"named twice":     `{"patterns":["./..."],"candidates":["a","a"]}`,
		"absolute":        `{"patterns":["./..."],"candidates":["/a"]}`,
		"empty directory": `{"patterns":["./..."],"candidates":[""]}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			inputs, outputs := t.TempDir(), t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(inputs, units.PlanName), []byte(plan), 0o600))
			err := build.Run(context.Background(), build.Options{
				Workspace: writeFixture(t), Plan: filepath.Join(inputs, units.PlanName), Outputs: outputs, Go: "go",
				Environment: os.Environ(),
			})
			require.Error(t, err)
			require.NoFileExists(t, filepath.Join(outputs, units.ReportName))
		})
	}
}

// The frozen environment overrides the job's, the target's settings are the toolchain's defaults,
// and cgo and the level are the toolchain's unless UNIT_CGO_ENABLED, UNIT_GOAMD64 or UNIT_GOARM64
// names them (B120, B130).
func TestTheEnvironmentIsFrozen(t *testing.T) {
	t.Parallel()
	frozen := []string{"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOWORK=off", "GOEXPERIMENT="}
	require.Equal(t, append([]string{"PATH=/bin"}, frozen...), build.Environment([]string{
		"PATH=/bin", "GOENV=/home/builder/env", "CGO_ENABLED=1", "GOTOOLCHAIN=auto", "GOARCH=amd64", "GOFLAGS=-mod=vendor",
		"GOWORK=/workspace/go.work", "GOEXPERIMENT=arenas", "GOOS=windows", "GOAMD64=v3", "GOARM64=v9.0",
	}), "the image's target settings go: the toolchain's defaults")
	require.Equal(t, append(append([]string{"PATH=/bin"}, frozen...), "CGO_ENABLED=0", "GOAMD64=v3", "GOARM64=v8.2"),
		build.Environment([]string{"GOARM64=v9.0", "UNIT_GOARM64=v8.2", "CGO_ENABLED=1", "UNIT_CGO_ENABLED=0", "PATH=/bin", "GOAMD64=v1", "UNIT_GOAMD64=v3"}),
		"the overrides name the settings, never the image's own values")
}

// writePlan writes a plan into a new inputs directory and answers its path.
func writePlan(t *testing.T, plan units.Plan) string {
	t.Helper()
	encoded, err := json.Marshal(plan)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), units.PlanName)
	require.NoError(t, os.WriteFile(path, encoded, 0o600))
	return path
}

// A build stopped before its end (the runner's stop, its timeout) writes no report: the compiles
// it cut are no failures of the tree, so its candidates are "the build did not report" (B120).
func TestAStoppedBuildWritesNoReport(t *testing.T) {
	t.Parallel()
	toolchain, err := exec.LookPath("go")
	require.NoError(t, err)
	wrapper, compiling := filepath.Join(t.TempDir(), "go"), filepath.Join(t.TempDir(), "compiling")
	script := "#!/bin/sh\nif [ \"$1\" = list ]; then exec '" + toolchain + "' \"$@\"; fi\ntouch '" + compiling + "'\nexec sleep 60\n"
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700)) //nolint:gosec // G306: the test's toolchain, executable
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		for ctx.Err() == nil {
			if _, err := os.Stat(compiling); err == nil {
				cancel() // the stop arrives while the first compile runs
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()
	outputs := t.TempDir()
	began := time.Now()
	err = build.Run(ctx, build.Options{
		Workspace: writeFixture(t), Plan: writePlan(t, units.Plan{Patterns: []string{"./..."}, Candidates: []string{".", "external"}}),
		Outputs: outputs, Go: wrapper, Environment: os.Environ(),
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(began), 30*time.Second, "the stopped compile ended with the build")
	require.NoFileExists(t, filepath.Join(outputs, units.ReportName))
}

// A toolchain that cannot list writes no report: no go at the given path, or a go.mod whose go line
// is newer than the image's toolchain, which GOTOOLCHAIN=local never replaces (B120).
func TestAToolchainThatCannotListWritesNoReport(t *testing.T) {
	t.Parallel()
	newer := writeFixture(t)
	require.NoError(t, os.WriteFile(filepath.Join(newer, "go.mod"), []byte("module "+fixtureModule+"\n\ngo 1.999\n"), 0o600))
	for name, options := range map[string]build.Options{
		"no go":         {Workspace: writeFixture(t), Go: filepath.Join(t.TempDir(), "go")},
		"newer go line": {Workspace: newer, Go: "go"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			options.Plan = writePlan(t, units.Plan{Patterns: []string{"./..."}, Candidates: []string{"."}})
			options.Outputs, options.Environment = t.TempDir(), jobEnvironment(t)
			require.Error(t, build.Run(t.Context(), options))
			require.NoFileExists(t, filepath.Join(options.Outputs, units.ReportName))
		})
	}
}

// The build stamps no version control information, so it runs no git: in a checkout that is a
// repository, a git that fails fails neither a command's listing nor its compile (Go answers
// "error obtaining VCS status" to both without -buildvcs=false). Test binaries are never stamped
// (`go test -c`), so a command is where it shows.
func TestTheBuildRunsNoGit(t *testing.T) {
	t.Parallel()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git to make the checkout a repository")
	}
	workspace := writeFixture(t)
	for _, arguments := range [][]string{{"init", "-q"}, {"add", "-A"}, {"-c", "user.name=builder", "-c", "user.email=builder@example.com", "commit", "-qm", "the tree"}} {
		command := exec.CommandContext(t.Context(), "git", arguments...)
		command.Dir = workspace
		require.NoError(t, command.Run(), arguments)
	}
	failing := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(failing, "git"), []byte("#!/bin/sh\nexit 1\n"), 0o700)) //nolint:gosec // G306: executable
	outputs := t.TempDir()
	require.NoError(t, build.Run(t.Context(), build.Options{
		Workspace: workspace, Plan: writePlan(t, units.Plan{Patterns: []string{"./..."}, Candidates: []string{"cmd/tool"}}),
		Outputs: outputs, Go: "go", Environment: append(jobEnvironment(t), "PATH="+failing+string(os.PathListSeparator)+os.Getenv("PATH")),
	}))
	raw, err := os.ReadFile(filepath.Join(outputs, units.ReportName)) //nolint:gosec // G304: below the test's temporary directory
	require.NoError(t, err)
	log, _ := os.ReadFile(filepath.Join(outputs, units.LogName(0))) //nolint:gosec // G304: below the test's temporary directory
	require.Contains(t, string(raw), `"state":"compiled"`, string(log))
}

// A listing that fails after some of its output keeps go list's standard error as the log of each
// candidate it did not list, which is then failed.
func TestAListingCutShortKeepsItsError(t *testing.T) {
	t.Parallel()
	toolchain, err := exec.LookPath("go")
	require.NoError(t, err)
	wrapper := filepath.Join(t.TempDir(), "go")
	script := "#!/bin/sh\nif [ \"$1\" = list ]; then '" + toolchain + "' list -e -json ./tagged; echo 'go list broke here' >&2; exit 1; fi\nexec '" + toolchain + "' \"$@\"\n"
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700)) //nolint:gosec // G306: the test's toolchain, executable
	outputs := t.TempDir()
	require.NoError(t, build.Run(t.Context(), build.Options{
		Workspace: writeFixture(t), Plan: writePlan(t, units.Plan{Patterns: []string{"./..."}, Candidates: []string{"tagged", "external"}}),
		Outputs: outputs, Go: wrapper, Environment: jobEnvironment(t),
	}))
	raw, err := os.ReadFile(filepath.Join(outputs, units.ReportName)) //nolint:gosec // G304: below the test's temporary directory
	require.NoError(t, err)
	var report []units.ReportEntry
	require.NoError(t, json.Unmarshal(raw, &report))
	require.Equal(t, []string{units.StateCompiled, units.StateFailed}, []string{report[0].State, report[1].State})
	log, err := os.ReadFile(filepath.Join(outputs, units.LogName(1))) //nolint:gosec // G304: below the test's temporary directory
	require.NoError(t, err)
	require.Contains(t, string(log), "go list did not list external")
	require.Contains(t, string(log), "go list broke here")
}

// A toolchain whose child (the sandbox's cache program) holds its output past the wait's delay
// after an exit 0 compiled: the delay ends the wait, not the compile.
func TestACompileWhoseChildOutlivesItStillCompiled(t *testing.T) {
	t.Parallel()
	toolchain, err := exec.LookPath("go")
	require.NoError(t, err)
	wrapper := filepath.Join(t.TempDir(), "go")
	script := "#!/bin/sh\n'" + toolchain + "' \"$@\"\nstatus=$?\nif [ \"$1\" != list ]; then sleep 8 >&2 & fi\nexit $status\n"
	require.NoError(t, os.WriteFile(wrapper, []byte(script), 0o700)) //nolint:gosec // G306: the test's toolchain, executable
	outputs := t.TempDir()
	require.NoError(t, build.Run(t.Context(), build.Options{
		Workspace: writeFixture(t), Plan: writePlan(t, units.Plan{Patterns: []string{"./..."}, Candidates: []string{"tagged"}}),
		Outputs: outputs, Go: wrapper, Environment: jobEnvironment(t),
	}))
	raw, err := os.ReadFile(filepath.Join(outputs, units.ReportName)) //nolint:gosec // G304: below the test's temporary directory
	require.NoError(t, err)
	require.Contains(t, string(raw), `"state":"compiled"`)
}
