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
	"go.mod":                 "module " + fixtureModule + "\n\ngo 1.21\n\ntoolchain go1.999.0\n",
	"root.go":                "package fixture\n\nfunc Root() int { return 1 }\n",
	"root_test.go":           "package fixture\n\nimport \"testing\"\n\nfunc TestRoot(t *testing.T) { _ = Root() }\n",
	"broken/broken.go":       "package broken\n\nvar Broken int = \"text\"\n",
	"tagged/tagged.go":       "package tagged\n",
	"tagged/tagged_test.go":  "//go:build integration\n\npackage tagged\n\nimport \"testing\"\n\nfunc TestTagged(t *testing.T) {}\n",
	"excluded/excluded.go":   "//go:build never\n\npackage excluded\n",
	"external/external.go":   "package external\n",
	"external/use_test.go":   "package external_test\n\nimport \"testing\"\n\nfunc TestUse(t *testing.T) {}\n",
	"racefree/racefree.go":   "package racefree\n",
	"racefree/plain_test.go": "//go:build !race\n\npackage racefree\n\nimport \"testing\"\n\nfunc TestPlain(t *testing.T) {}\n",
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
	plan := units.Plan{Patterns: []string{"./..."}, Candidates: []string{".", "broken", "tagged", "excluded", "external"}}
	result := runBuild(t, plan)

	require.Equal(t, []units.ReportEntry{
		{Directory: ".", ImportPath: fixtureModule, State: units.StateCompiled, Tests: true, Binary: binary(0)},
		{Directory: "broken", ImportPath: fixtureModule + "/broken", State: units.StateFailed},
		{Directory: "tagged", ImportPath: fixtureModule + "/tagged", State: units.StateCompiled},
		{Directory: "excluded", ImportPath: fixtureModule + "/excluded", State: units.StateExcluded},
		{Directory: "external", ImportPath: fixtureModule + "/external", State: units.StateCompiled, Tests: true, Binary: binary(4)},
	}, result.report)
	for _, index := range []int{0, 4} {
		info, err := os.Stat(filepath.Join(result.outputs, units.BinaryName(index)))
		require.NoError(t, err)
		require.NotZero(t, info.Mode()&0o100, "a test binary")
	}
	for _, index := range []int{1, 2, 3} {
		require.NoFileExists(t, filepath.Join(result.outputs, units.BinaryName(index)))
	}
	log, err := os.ReadFile(filepath.Join(result.outputs, units.LogName(1)))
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

// The recipe's tags reach the listing and the compile: the tagged-out tests count again.
func TestTheRecipesTagsSelectFiles(t *testing.T) {
	t.Parallel()
	result := runBuild(t, units.Plan{Patterns: []string{"./tagged"}, Tags: []string{"integration"}, Candidates: []string{"tagged"}})
	require.Equal(t, []units.ReportEntry{
		{Directory: "tagged", ImportPath: fixtureModule + "/tagged", State: units.StateCompiled, Tests: true, Binary: binary(0)},
	}, result.report)
	require.FileExists(t, filepath.Join(result.outputs, units.BinaryName(0)))
}

// Under -race the build tag race holds: a package whose only test is `//go:build !race` compiles
// and is no unit. -race needs cgo, which the toolchain decides per host (B120).
func TestATestTaggedNotRaceIsNoUnitUnderRace(t *testing.T) {
	t.Parallel()
	cgo, err := exec.CommandContext(context.Background(), "go", "env", "CGO_ENABLED").Output()
	require.NoError(t, err)
	if strings.TrimSpace(string(cgo)) != "1" {
		t.Skip("-race needs cgo, which this toolchain has off")
	}
	result := runBuild(t, units.Plan{Patterns: []string{"./racefree"}, Race: true, Candidates: []string{"racefree"}})
	require.Equal(t, []units.ReportEntry{
		{Directory: "racefree", ImportPath: fixtureModule + "/racefree", State: units.StateCompiled},
	}, result.report)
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

// The frozen environment overrides the job's, and cgo is the toolchain's unless the server's
// UNIT_CGO_ENABLED names it (B120).
func TestTheEnvironmentIsFrozen(t *testing.T) {
	t.Parallel()
	frozen := []string{"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOWORK=off", "GOEXPERIMENT="}
	require.Equal(t, append([]string{"PATH=/bin", "GOARCH=amd64"}, frozen...), build.Environment([]string{
		"PATH=/bin", "GOENV=/home/builder/env", "CGO_ENABLED=1", "GOTOOLCHAIN=auto", "GOARCH=amd64", "GOFLAGS=-mod=vendor",
		"GOWORK=/workspace/go.work", "GOEXPERIMENT=arenas",
	}))
	require.Equal(t, append(append([]string{"PATH=/bin"}, frozen...), "CGO_ENABLED=0"),
		build.Environment([]string{"CGO_ENABLED=1", "UNIT_CGO_ENABLED=0", "PATH=/bin"}))
}
