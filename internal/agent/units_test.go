package agent_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/units"
)

// runtimeNever is a runtime no test of a job's making reaches.
type runtimeNever struct{}

var errNever = errors.New("no runtime in this test")

func (runtimeNever) Digest(context.Context, string) (string, error) { return "", errNever }

func (runtimeNever) CreateNetwork(context.Context, string, map[string]string) error { return errNever }

func (runtimeNever) RemoveNetwork(context.Context, string) error { return errNever }

func (runtimeNever) CreateContainer(context.Context, engine.ContainerSpec) (string, error) {
	return "", errNever
}
func (runtimeNever) StartContainer(context.Context, string) error  { return errNever }
func (runtimeNever) KillContainer(context.Context, string) error   { return errNever }
func (runtimeNever) RemoveContainer(context.Context, string) error { return errNever }
func (runtimeNever) CreateOverlayVolume(context.Context, string, map[string]string, engine.Overlay) error {
	return errNever
}
func (runtimeNever) RemoveVolume(context.Context, string) error { return errNever }
func (runtimeNever) ListOwnVolumes(context.Context) ([]engine.VolumeSummary, error) {
	return nil, errNever
}

func (runtimeNever) RunOneShot(context.Context, engine.OneShot) (int64, error) { return 0, errNever }

func (runtimeNever) InspectContainer(context.Context, string) (engine.ContainerState, error) {
	return engine.ContainerState{}, errNever
}

func (runtimeNever) ListOwnContainers(context.Context) ([]engine.ContainerSummary, error) {
	return nil, errNever
}

func (runtimeNever) ListOwnNetworks(context.Context) ([]engine.NetworkSummary, error) {
	return nil, errNever
}

func (runtimeNever) CgroupDriver(context.Context) (string, string, error) { return "", "", errNever }

// unitAgent is an amd64 agent's executions over a data directory, with one build whose binary 0 it
// keeps.
type unitAgent struct {
	executions agent.Executions
	data       string
	build      uuid.UUID
	binarySHA  string
}

func newUnitAgent(t *testing.T) unitAgent {
	t.Helper()
	return newUnitAgentWith(t, 0)
}

// newUnitAgentWith is newUnitAgent with a build's outputs bound of outputsBytes (the default for 0).
func newUnitAgentWith(t *testing.T, outputsBytes int64) unitAgent {
	t.Helper()
	data := t.TempDir()
	logs, err := runlog.New(&runlog.Options{DataDirectory: filepath.Join(data, "agent")})
	require.NoError(t, err)
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: filepath.Join(data, "builder"),
		Runtime: runtimeNever{}, Cgroups: execute.Cgroups{Root: t.TempDir()}, Logs: logs,
		Checkout: func(context.Context, execute.Assignment, string) error { return errNever },
	})
	require.NoError(t, err)
	outputs := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outputs, "0.test"), []byte("a test binary"), 0o700)) //nolint:gosec // G306: executable
	require.NoError(t, os.WriteFile(filepath.Join(outputs, units.ReportName), []byte("[]"), 0o600))
	build := uuid.New()
	_, err = executor.KeepBuild(t.Context(), build, outputs, 1<<20)
	require.NoError(t, err)
	sum := sha256.Sum256([]byte("a test binary"))
	return unitAgent{
		executions: agent.ExecutionsOf(agent.ExecutionsOptions{
			Executor: executor, Runtime: runtimeNever{}, Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
			BuildOutputsBytes: outputsBytes,
		}),
		data: data, build: build, binarySHA: hex.EncodeToString(sum[:]),
	}
}

func (a unitAgent) unit(shape func(*protocol.UnitAssignment)) protocol.Assign {
	unit := &protocol.UnitAssignment{
		Build: a.build, Binary: protocol.UnitBinary{Index: 0, SHA256: a.binarySHA}, Directory: "internal/x",
		Flags: []string{model.UnitFlagShort}, TimeoutSeconds: 90, Environment: model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"},
	}
	shape(unit)
	return protocol.Assign{Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindUnit, Run: uuid.New(), Unit: unit}
}

// A unit's job is its build's test binary, as an input, run in its package's directory with the
// fixed flags, its timeout and its run flags, in the run's Go environment with every target setting
// named; its sandbox's timeout leaves the binary's own timer the first word (B123, B130).
func TestAUnitsJobIsItsBuildsBinary(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	assign := unitAgent.unit(func(*protocol.UnitAssignment) {})
	job, refused := agent.JobOf(unitAgent.executions, assign)
	require.Nil(t, refused)
	require.Equal(t, []string{
		"/opt/builder/inputs/0.test", "-test.v=test2json", "-test.paniconexit0", "-test.testlogfile=/opt/builder/outputs/testlog",
		"-test.timeout=90s", "-test.short",
	}, job.Command)
	require.Equal(t, "internal/x", job.Directory)
	require.Equal(t, 90*time.Second+30*time.Second, job.Timeout)
	require.Equal(t, []execute.Input{{
		Name: "0.test", Path: filepath.Join(unitAgent.data, "agent", "runs", unitAgent.build.String(), "bin", "0.test"), SHA256: unitAgent.binarySHA,
	}}, job.Inputs)
	require.Equal(t, append([]string{"BUILDER_RUN_ID=" + assign.Run.String(), "BUILDER_ASSIGNMENT_ID=" + assign.Assignment.String()},
		model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"}.JobVariables()...), job.Environment)

	root, refused := agent.JobOf(unitAgent.executions, unitAgent.unit(func(unit *protocol.UnitAssignment) { unit.Directory = "." }))
	require.Nil(t, refused)
	require.Empty(t, root.Directory, "the root package runs in /workspace")
}

// A unit or a build that names another GOARCH than the agent's, or a unit whose binary the agent
// does not keep, ends errored before anything runs; the binary's hash is checked once placed
// (B120, B123).
func TestAUnitRunsJobIsRefusedWhenItIsNotWhatWasKeyed(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	_, refused := agent.JobOf(unitAgent.executions, unitAgent.unit(func(unit *protocol.UnitAssignment) {
		unit.Environment = model.GoEnvironment{GoArch: "arm64", GoARM64: "v8.0"}
	}))
	require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: "the unit names GOARCH arm64, the agent runs amd64"}, refused)

	build := protocol.Assign{
		Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindBuild, Run: uuid.New(),
		Build: &protocol.BuildAssignment{Plan: units.Plan{Patterns: []string{"./..."}, Candidates: []string{"."}}, Environment: model.GoEnvironment{GoArch: "arm64"}},
	}
	_, refused = agent.JobOf(unitAgent.executions, build)
	require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: "the build names GOARCH arm64, the agent runs amd64"}, refused)

	_, refused = agent.JobOf(unitAgent.executions, unitAgent.unit(func(unit *protocol.UnitAssignment) { unit.Binary.Index = 7 }))
	require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: "the agent keeps no test binary 7.test of the unit's build"}, refused)
	unit, refused := agent.JobOf(unitAgent.executions, unitAgent.unit(func(*protocol.UnitAssignment) {}))
	require.Nil(t, refused)
	require.Equal(t, unitAgent.binarySHA, unit.Inputs[0].SHA256, "the placed binary is checked by the hash its build's agent took")
}

// A build's job is the agent's own `units build` with the plan as its input, in the run's Go
// environment (B120).
func TestABuildsJobIsTheAgentsOwnBuild(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	assign := protocol.Assign{
		Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindBuild, Run: uuid.New(), Timeout: 600,
		Build: &protocol.BuildAssignment{
			Plan: units.Plan{Patterns: []string{"./..."}, Candidates: []string{"."}}, Environment: model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"},
		},
	}
	job, refused := agent.JobOf(unitAgent.executions, assign)
	require.Nil(t, refused)
	require.Equal(t, []string{"/opt/builder/builder", "units", "build"}, job.Command)
	require.Equal(t, 600*time.Second, job.Timeout)
	require.Equal(t, []execute.Input{{Name: "plan.json", Path: filepath.Join(unitAgent.data, "agent", "runs", assign.Assignment.String(), "plan.json")}}, job.Inputs)
	require.Contains(t, job.Environment, "GOARCH=amd64")
	require.NoFileExists(t, job.Inputs[0].Path, "the job's done ends the plan")
}

// A unit's results are its exit status, the evidence its stream gives with it, and its input log as
// the binary wrote it; a unit that never exited has none (B123).
func TestAUnitsResultsAreItsExitStatusStreamAndInputLog(t *testing.T) {
	t.Parallel()
	sandbox := t.TempDir()
	outputs := filepath.Join(sandbox, "outputs")
	require.NoError(t, os.MkdirAll(outputs, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(outputs, execute.InputLogName), []byte("# test log\nopen /workspace/data\n"), 0o600))
	stream, err := units.ReadStream(strings.NewReader("\x16=== RUN   TestA\n\x16--- FAIL: TestA (0.25s)\n\x16FAIL\n"))
	require.NoError(t, err)
	exited := 1
	encoded, failed := agent.UnitResults(t.Context(), execute.Result{Outcome: model.Outcome{Verdict: model.VerdictRed, ExitCode: &exited}, Outputs: outputs}, stream)
	require.Nil(t, failed)
	results, err := units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)
	require.Equal(t, 1, results.ExitStatus)
	require.True(t, results.Evidence.Complete)
	require.Equal(t, 1, results.Evidence.Failed)
	require.Equal(t, []byte("# test log\nopen /workspace/data\n"), results.InputLog)

	encoded, failed = agent.UnitResults(t.Context(), execute.Result{Outcome: model.Outcome{Verdict: model.VerdictRed, Summary: "timed out"}, Outputs: outputs}, stream)
	require.Nil(t, failed)
	require.Nil(t, encoded, "no exit status, no results")
}

// A build's settlement removes its binaries: the leader settles it after every unit of its run
// (B120).
func TestABuildsSettlementRemovesItsBinaries(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	bin := filepath.Join(unitAgent.data, "agent", "runs", unitAgent.build.String(), "bin")
	require.DirExists(t, bin)
	unitAgent.executions.Settled(runs.Pair{Assignment: uuid.New(), Fence: 1})
	require.DirExists(t, bin, "another pair's settlement keeps them")
	unitAgent.executions.Settled(runs.Pair{Assignment: unitAgent.build, Fence: 1})
	require.NoDirExists(t, bin)
}

// A build whose outputs exceed the agent's bound ends errored naming it (B123).
func TestABuildPastItsOutputsBoundIsErrored(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgentWith(t, 64)
	outputs := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outputs, "0.test"), make([]byte, 65), 0o700)) //nolint:gosec // G306: executable
	exited := 0
	results, failed := agent.BuildResultsOf(t.Context(), unitAgent.executions, uuid.New(), execute.Result{Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exited}, Outputs: outputs})
	require.Nil(t, results)
	require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: "the build's outputs exceed 64 bytes"}, failed)
	require.Equal(t, "4 GiB", agent.SizeOf(agent.DefaultBuildOutputsBytes), "a setting in GiB is named so")
}
