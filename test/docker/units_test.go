//go:build docker

package docker

import (
	"cmp"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// goImage is the sandbox image of the units' tests: Go's own, without a C compiler, the version and
// digest the server's image builds with (docker/server.Dockerfile, go.mod's go 1.26). CI names another registry of
// the same images in IMAGE_LIBRARY.
var goImage = cmp.Or(os.Getenv("IMAGE_LIBRARY"), "public.ecr.aws/docker/library") + "/golang:1.26-alpine@sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab"

// unitsModule is a tree with a package whose test reads a file of its testdata, and one that does
// not compile.
var unitsModule = map[string]string{
	"go.mod":             "module example.com/units\n\ngo 1.21\n",
	"units.go":           "package units\n\nfunc Answer() int { return 42 }\n",
	"units_test.go":      "package units\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\nfunc TestAnswer(t *testing.T) {\n\tif _, err := os.ReadFile(\"testdata/input.txt\"); err != nil {\n\t\tt.Fatal(err)\n\t}\n\tif Answer() != 42 {\n\t\tt.Fatal(Answer())\n\t}\n}\n",
	"testdata/input.txt": "an input\n",
	"broken/broken.go":   "package broken\n\nvar Broken int = \"text\"\n",
}

// A unit run on the runtime: the build compiles the plan's candidates with the image's toolchain in
// the run's Go environment and reports them; the agent keeps the binary by its own hash; the unit
// runs that binary in its package's directory and reports its exit status, its tests and its input
// log; the build's settlement removes the binaries (B120, B123).
func TestAUnitRunOnTheRuntime(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	side.tree = unitsModule
	removableBySuite(t, filepath.Join(side.data, "cache")) // the go caches the sandboxes filled
	dockerCommand(t, "pull", "--quiet", goImage)
	architecture := protocol.Architecture{GoArch: runtime.GOARCH}
	environment := model.GoEnvironment{GoArch: runtime.GOARCH}
	if runtime.GOARCH == "amd64" {
		architecture.GoAMD64, environment.GoAMD64 = "v1", "v1"
	} else {
		architecture.GoARM64, environment.GoARM64 = "v8.0", "v8.0"
	}
	stored, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: filepath.Join(side.data, "agent", "binaries"), Files: filesAtHand{directory: t.TempDir()}})
	require.NoError(t, err)
	require.NoError(t, stored.Load())
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{
		Binaries: stored,
		Executor: side.executor, Runtime: side.engine, Objects: objectsAtHand{}, Architecture: architecture,
		Limits: protocol.Limits{CPUs: 2, Memory: 1 << 30, Processes: 512}, TmpfsBytes: 256 << 20, // go's work directories in /tmp (B90)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	project, run := uuid.New(), uuid.New()
	plan := units.Plan{Patterns: []string{"./..."}, Candidates: []string{".", "broken"}}
	build := protocol.Assign{
		Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindBuild, Run: run, Project: project, Image: goImage,
		Timeout: 240, Build: &protocol.BuildAssignment{Plan: plan, Environment: environment},
	}
	built := executions.Execute(ctx, build, func(time.Time) {})
	t.Cleanup(func() { _, _ = built.Release(context.Background()) }) // a failed check's sandbox goes too
	require.Equal(t, "green", built.Outcome.Verdict, "%s: %s", built.Outcome.Summary, logOf(t, side, build.Assignment))
	results, err := units.DecodeBuildResults(built.UnitResults)
	require.NoError(t, err)
	binaries := map[int]bool{}
	for _, binary := range results.Binaries {
		binaries[binary.Index] = true
	}
	checked := units.Check(plan, "example.com/units", results.Report, binaries)
	require.Equal(t, units.StateCompiled, checked[0].Entry.State, checked[0].Notice)
	require.Equal(t, units.StateFailed, checked[1].Entry.State, checked[1].Notice)
	require.Len(t, results.Logs, 1)
	require.Contains(t, string(results.Logs[0].Text), "cannot use")
	_, err = built.Release(ctx)
	require.NoError(t, err)

	kept := filepath.Join(side.data, "agent", "runs", build.Assignment.String(), "bin", units.BinaryName(0))
	unit := protocol.Assign{
		Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindUnit, Run: run, Project: project, Image: goImage,
		Unit: &protocol.UnitAssignment{
			Build: build.Assignment, Binary: protocol.UnitBinary{Index: 0, SHA256: results.Binaries[0].SHA256}, Directory: ".",
			Flags: []string{model.UnitFlagShort}, TimeoutSeconds: 60, Environment: environment,
		},
	}
	ran := executions.Execute(ctx, unit, func(time.Time) {})
	t.Cleanup(func() { _, _ = ran.Release(context.Background()) })
	require.Equal(t, "green", ran.Outcome.Verdict, "%s: %s", ran.Outcome.Summary, logOf(t, side, unit.Assignment))
	unitResults, err := units.DecodeUnitRunResults(ran.UnitResults)
	require.NoError(t, err)
	require.Equal(t, 0, unitResults.ExitStatus)
	require.True(t, unitResults.Evidence.Complete, unitResults.Evidence.Reason)
	require.Equal(t, 1, unitResults.Evidence.Passed)
	require.Contains(t, string(unitResults.InputLog), "testdata/input.txt", "the input log names what the test read")
	log, err := os.ReadFile(filepath.Join(side.data, "agent", "runs", unit.Assignment.String(), "log"))
	require.NoError(t, err)
	require.Contains(t, string(log), "--- PASS: TestAnswer", "the unit's log is Go's plain test text")
	require.NotContains(t, string(log), "\x16", "without test2json's markers")
	_, err = ran.Release(ctx)
	require.NoError(t, err)

	executions.Settled(runs.Pair{Assignment: build.Assignment, Fence: build.Fence})
	require.NoFileExists(t, kept, "the build's settlement removes its binaries")
}

// logOf is an assignment's log as the agent wrote it, for a failed check's message.
func logOf(t *testing.T, side *agentSide, assignment uuid.UUID) string {
	t.Helper()
	log, _ := os.ReadFile(filepath.Join(side.data, "agent", "runs", assignment.String(), "log")) //nolint:gosec // G304: the test's own directory
	return string(log)
}
