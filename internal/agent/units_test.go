package agent_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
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

func (runtimeNever) CreateContainer(context.Context, containers.ContainerSpec) (string, error) {
	return "", errNever
}
func (runtimeNever) StartContainer(context.Context, string) error  { return errNever }
func (runtimeNever) KillContainer(context.Context, string) error   { return errNever }
func (runtimeNever) RemoveContainer(context.Context, string) error { return errNever }
func (runtimeNever) InspectContainer(context.Context, string) (containers.ContainerState, error) {
	return containers.ContainerState{}, errNever
}

func (runtimeNever) ListOwnContainers(context.Context) ([]containers.ContainerSummary, error) {
	return nil, errNever
}

func (runtimeNever) ListOwnNetworks(context.Context) ([]containers.NetworkSummary, error) {
	return nil, errNever
}

func (runtimeNever) CgroupDriver(context.Context) (string, string, error) { return "", "", errNever }

// filesAtHand is the server's files in memory: what was put, by its hash, and the names.
type filesAtHand struct {
	mutex sync.Mutex
	kept  map[string][]byte
	names []string
	fault error // every Put's and Get's, when set
}

func (f *filesAtHand) Put(_ context.Context, _ uuid.UUID, name, path string, _ bool) (string, error) {
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's own file
	if err != nil {
		return "", err
	}
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.fault != nil {
		return "", f.fault
	}
	sum := sha256.Sum256(content)
	hash := hex.EncodeToString(sum[:])
	f.kept[hash] = content
	f.names = append(f.names, name)
	return hash, nil
}

func (f *filesAtHand) Get(_ context.Context, _ uuid.UUID, hash, destination string, _ bool) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	content, found := f.kept[hash]
	switch {
	case f.fault != nil:
		return f.fault
	case !found:
		return hostshare.ErrNoFile
	}
	return os.WriteFile(destination, content, 0o700) //nolint:gosec // G306: executable
}

// unitAgent is an amd64 agent's executions over a data directory, with one build whose binary 0 it
// keeps.
type unitAgent struct {
	executions agent.Executions
	data       string
	build      uuid.UUID
	binarySHA  string
	files      *filesAtHand
}

func newUnitAgent(t *testing.T) unitAgent {
	t.Helper()
	return newUnitAgentWith(t, 0)
}

// newUnitAgentWith is newUnitAgent with a build's outputs bound of outputsBytes (the default for 0).
func newUnitAgentWith(t *testing.T, outputsBytes int64, limits ...protocol.Limits) unitAgent {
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
	files := &filesAtHand{kept: map[string][]byte{hex.EncodeToString(sum[:]): []byte("a test binary")}}
	binaries, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: filepath.Join(data, "agent", "binaries"), Files: files})
	require.NoError(t, err)
	require.NoError(t, binaries.Load())
	sandbox := protocol.Limits{}
	if len(limits) > 0 {
		sandbox = limits[0]
	}
	return unitAgent{
		files: files,
		executions: agent.ExecutionsOf(agent.ExecutionsOptions{
			Executor: executor, Runtime: runtimeNever{}, Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"},
			BuildOutputsBytes: outputsBytes, Binaries: binaries, Objects: &storesUnlisted{}, Limits: sandbox,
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
		Name: "0.test", Path: filepath.Join(unitAgent.data, "agent", "binaries", unitAgent.binarySHA), SHA256: unitAgent.binarySHA,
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

	_, refused = agent.JobOf(unitAgent.executions, unitAgent.unit(func(unit *protocol.UnitAssignment) { unit.Binary.SHA256 = strings.Repeat("0", 64) }))
	require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: "the unit's test binary 0.test could not be fetched: the server has no such file of the run"}, refused)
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

// storesUnlisted is an object store whose stores cannot be listed.
type storesUnlisted struct{ objectsFailing }

func (*storesUnlisted) Idle() ([]*hostshare.IdleStore, error) { return nil, errNever }

// Only a cleanup under the floor is offered test binaries and object stores, beside the caches; that
// one kind cannot be listed is reported and keeps back none of the others (B172).
func TestOnlyUnderTheFloorBinariesAndStoresAreOffered(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	_, refused := agent.JobOf(unitAgent.executions, unitAgent.unit(func(*protocol.UnitAssignment) {}))
	require.Nil(t, refused)
	directory := filepath.Join(unitAgent.data, "cache", uuid.NewString(), "go-mod")
	require.NoError(t, os.MkdirAll(directory, 0o750))
	twoHours := time.Now().Add(-2 * time.Hour)
	require.NoError(t, os.Chtimes(directory, twoHours, twoHours))

	pieces, err := unitAgent.executions.Unused(t.Context(), false)
	require.NoError(t, err)
	require.Len(t, pieces.Removables, 1)
	require.Empty(t, pieces.Unreadable)

	whole, err := unitAgent.executions.Unused(t.Context(), true)
	require.NoError(t, err)
	require.Len(t, whole.Removables, 2, "the project's caches and the binary no job holds any more")
	require.ErrorIs(t, errors.Join(whole.Unreadable...), errNever)
}

// A build whose outputs exceed the agent's bound ends errored naming it (B123).
func TestABuildPastItsOutputsBoundIsErrored(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgentWith(t, 64)
	outputs := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outputs, "0.test"), make([]byte, 65), 0o700)) //nolint:gosec // G306: executable
	exited := 0
	results, failed := agent.BuildResultsOf(t.Context(), unitAgent.executions, uuid.New(), &execute.Result{Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exited}, Outputs: outputs})
	require.Nil(t, results)
	require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: "the build's outputs exceed 64 bytes"}, failed)
	require.Equal(t, "4 GiB", agent.SizeOf(agent.DefaultBuildOutputsBytes), "a setting in GiB is named so")
}

// A build's binaries are on the server before it answers its results, so a unit on a host that
// never ran the build takes its binary from there; a build whose binaries cannot be stored is
// errored (B143).
func TestABuildStoresItsBinariesBeforeItAnswers(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	outputs := func() string {
		directory := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(directory, "0.test"), []byte("built here"), 0o700)) //nolint:gosec // G306: executable
		require.NoError(t, os.WriteFile(filepath.Join(directory, units.ReportName), []byte("[]"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(directory, units.StepsName), []byte(`{"list":1000000,"compile":2000000}`), 0o600))
		return directory
	}
	exited := 0
	result := &execute.Result{Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exited}, Outputs: outputs()}

	results, failed := agent.BuildResultsOf(t.Context(), unitAgent.executions, uuid.New(), result)

	require.Nil(t, failed)
	require.NotNil(t, results)
	require.Contains(t, string(result.Stages.JSON()), `"list":1,"compile":2,"keep":`, "the job's steps and the agent's are its stages")
	require.Contains(t, string(result.Stages.JSON()), `"upload":`)

	// a build stopped before its end answers no results and keeps the times it has, only those
	stopped := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(stopped, units.StepsName), []byte(`{"list":1000000}`), 0o600))
	cut := &execute.Result{Outcome: model.Outcome{Verdict: model.VerdictRed, TimedOut: true}, Outputs: stopped}
	none, refused := agent.BuildResultsOf(t.Context(), unitAgent.executions, uuid.New(), cut)
	require.Nil(t, none)
	require.Nil(t, refused)
	require.JSONEq(t, `{"list":1}`, string(cut.Stages.JSON()))
	require.Equal(t, []string{"binaries/0.test"}, unitAgent.files.names)
	sum := sha256.Sum256([]byte("built here"))
	require.FileExists(t, filepath.Join(unitAgent.data, "agent", "binaries", hex.EncodeToString(sum[:])), "the host's own units need no transfer")

	unitAgent.files.fault = hostshare.ErrNoServerRoom
	result.Outputs = outputs()
	results, failed = agent.BuildResultsOf(t.Context(), unitAgent.executions, uuid.New(), result)
	require.Nil(t, results)
	require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: "the build's test binaries could not be stored: the server has no room for them"}, failed)
}

// A build ends 0 also when a compile met a full disk, which it reports as that package's failure:
// after a full disk no candidate that failed or went unreported is judged, the build is `errored`
// (B179).
func TestABuildOnAFullDiskIsNoCompileFailure(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	const compiled = `{"directory":".","importPath":"example.com/m","state":"compiled","tests":false,"binary":null}`
	const failed = `{"directory":".","importPath":"example.com/m","state":"failed","tests":false,"binary":null}`
	for name, test := range map[string]struct {
		report     string
		candidates []string
		full       bool
		errored    bool
	}{
		"a failed compile":                 {"[" + failed + "]", []string{"."}, true, true},
		"a candidate not reported":         {"[" + compiled + "]", []string{".", "a"}, true, true},
		"a report cut short":               {`[{"directory":`, []string{"."}, true, true},
		"all compiled":                     {"[" + compiled + "]", []string{"."}, true, false},
		"a failed compile with room":       {"[" + failed + "]", []string{"."}, false, false},
		"a candidate unreported with room": {"[]", []string{"."}, false, false},
	} {
		outputs := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(outputs, units.ReportName), []byte(test.report), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(outputs, units.StepsName), []byte(`{}`), 0o600))
		exited := 0
		result := &execute.Result{Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exited}, Outputs: outputs}
		if test.full {
			result.OutOfRoom = execute.SummaryDiskFull
		}

		results, refused := agent.BuildResultsOf(t.Context(), unitAgent.executions, uuid.New(), result, test.candidates...)

		if test.errored {
			require.Nil(t, results, name)
			require.Equal(t, &protocol.Outcome{Verdict: "errored", Summary: execute.SummaryDiskFull}, refused, name)
			continue
		}
		require.Nil(t, refused, name)
		require.NotNil(t, results, name)
	}
}

// A transfer the caller's end cut is named so, though it reads like an unreachable server.
func TestACutTransferIsNamedByItsCallersEnd(t *testing.T) {
	t.Parallel()
	expired, cancelExpired := context.WithDeadline(t.Context(), time.Now())
	defer cancelExpired()
	stopped, stop := context.WithCancel(t.Context())
	stop()
	cut := fmt.Errorf("%w: cut", hostshare.ErrUnavailable)

	require.Equal(t, "the transfer ran out of its time", agent.TransferFault(expired, cut))
	require.Equal(t, "the run was stopped", agent.TransferFault(stopped, cut))
	require.Equal(t, "the server could not be reached", agent.TransferFault(t.Context(), cut))
}

// No more compiles side by side than there is to compile: one candidate is never compiled beside
// another, so a kill of it is final.
func TestABuildHasNoMoreWorkersThanCandidates(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgentWith(t, 0, protocol.Limits{CPUs: 8, Memory: 16 << 30, Processes: 64})
	for candidates, command := range map[int][]string{
		1: {"/opt/builder/builder", "units", "build"},
		3: {"/opt/builder/builder", "units", "build", "--workers=3"},
		9: {"/opt/builder/builder", "units", "build", "--workers=4"},
	} {
		job, refused := agent.JobOf(unitAgent.executions, protocol.Assign{
			Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindBuild, Run: uuid.New(), Timeout: 600,
			Build: &protocol.BuildAssignment{
				Plan: units.Plan{Patterns: []string{"./..."}, Candidates: make([]string, candidates)}, Environment: model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"},
			},
		})
		require.Nil(t, refused)
		require.Equal(t, command, job.Command, "%d candidates", candidates)
	}
}

// A unit whose test binary the host cannot store and a build whose plan it cannot write name the
// step.
func TestAUnitRunsJobTheHostCannotPlaceNamesAStep(t *testing.T) {
	t.Parallel()
	unitAgent := newUnitAgent(t)
	binaries, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: filepath.Join(t.TempDir(), "binaries"), Files: &fullDisk{}})
	require.NoError(t, err)
	require.NoError(t, binaries.Load())
	executions := agent.ExecutionsOf(agent.ExecutionsOptions{
		Architecture: protocol.Architecture{GoArch: "amd64", GoAMD64: "v1"}, Binaries: binaries, Objects: &objectsAtHand{},
	})
	execution := executions.Execute(t.Context(), unitAgent.unit(func(*protocol.UnitAssignment) {}), func(time.Time) {})
	require.Equal(t, &model.Unprepared{Stage: model.PreparationFetch}, execution.Unprepared)

	build := protocol.Assign{
		Type: protocol.TypeAssign, Assignment: uuid.New(), Fence: 1, Kind: protocol.KindBuild, Run: uuid.New(),
		Build: &protocol.BuildAssignment{Plan: units.Plan{Candidates: []string{"."}}, Environment: model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"}},
	}
	blocked := execute.RunDirectory(filepath.Join(unitAgent.data, "agent"), build.Assignment)
	require.NoError(t, os.MkdirAll(filepath.Dir(blocked), 0o750))
	require.NoError(t, os.WriteFile(blocked, nil, 0o600)) // no directory can be made there
	job, refused := agent.JobOf(unitAgent.executions, build)
	require.NotNil(t, refused)
	require.Equal(t, &model.Unprepared{Stage: model.PreparationDirectory}, job.Unprepared, refused.Summary)
}
