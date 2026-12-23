package execute_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// buildOutputs is what a build's job leaves in its outputs: two test binaries, a report, logs and
// a file of its own.
func buildOutputs(t *testing.T, report string, logs map[string][]byte) string {
	t.Helper()
	outputs := t.TempDir()
	for name, content := range map[string][]byte{"0.test": []byte("binary zero"), "2.test": []byte("binary two"), units.ReportName: []byte(report), "notes.txt": []byte("the job's own")} {
		require.NoError(t, os.WriteFile(filepath.Join(outputs, name), content, 0o700)) //nolint:gosec // G306: a test binary is executable
	}
	for name, content := range logs {
		require.NoError(t, os.WriteFile(filepath.Join(outputs, name), content, 0o600))
	}
	return outputs
}

func shaOf(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

// The agent keeps a build's test binaries by the hash it took itself, passes its report through as
// the job wrote it, sends its compile logs cut to their bounds and drops every other file (B120).
func TestTheAgentKeepsABuildsBinariesAndAnswersItsResults(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	build := uuid.New()
	long := append(append(bytes.Repeat([]byte("h"), units.CompileLogPart), bytes.Repeat([]byte("m"), 64)...), bytes.Repeat([]byte("t"), units.CompileLogPart)...)
	report := `[{"directory":".","importPath":"example.com/m","state":"compiled","tests":true,"binary":0}]`
	outputs := buildOutputs(t, report, map[string][]byte{"1.log": []byte("cannot use \"text\""), "3.log": long, "0.log": {}})

	results, err := agent.executor.KeepBuild(t.Context(), build, outputs, 1<<20)
	require.NoError(t, err)
	require.JSONEq(t, report, string(results.Report))
	require.Equal(t, []units.BuiltBinary{
		{Index: 0, SHA256: shaOf("binary zero"), Bytes: int64(len("binary zero"))},
		{Index: 2, SHA256: shaOf("binary two"), Bytes: int64(len("binary two"))},
	}, results.Binaries)
	require.Equal(t, []units.CompileLog{{Index: 1, Text: []byte("cannot use \"text\"")}, {Index: 3, Text: units.CutCompileLog(long)}}, results.Logs, "an empty log is none")
	require.NoError(t, results.Validate())
	binaries, err := os.ReadDir(filepath.Join(agent.data, "agent", "runs", build.String(), "bin"))
	require.NoError(t, err)
	names := []string{}
	for _, binary := range binaries {
		names = append(names, binary.Name())
	}
	require.Equal(t, []string{"0.test", "2.test"}, names, "only the binaries stay")
	kept, err := os.Stat(filepath.Join(agent.data, "agent", "runs", build.String(), "bin", "0.test"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o555), kept.Mode().Perm(), "a unit runs it whatever user the agent runs as")

	path, err := agent.executor.BuildBinary(build, 2)
	require.NoError(t, err)
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	require.Equal(t, "binary two", string(content))
	_, err = agent.executor.BuildBinary(build, 5)
	require.ErrorIs(t, err, execute.ErrBinaryMissing, "no such binary")

	require.NoError(t, agent.executor.RemoveBuild(build))
	require.NoDirExists(t, filepath.Join(agent.data, "agent", "runs", build.String()))
	require.NoError(t, agent.executor.RemoveBuild(build), "gone already is no error")
}

// A report that is not JSON is no report; the logs past their total travel as their notice (B120).
func TestABrokenReportIsNoneAndLogsPastTheirTotalAreNoticed(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	logs := map[string][]byte{}
	cut := 2*units.CompileLogPart + 64
	count := units.CompileLogsBytes/(2*units.CompileLogPart) + 2
	for index := range count {
		logs[units.LogName(index)] = bytes.Repeat([]byte("x"), cut)
	}
	results, err := agent.executor.KeepBuild(t.Context(), uuid.New(), buildOutputs(t, "[{", logs), 64<<20)
	require.NoError(t, err)
	require.JSONEq(t, "null", string(results.Report))
	require.Len(t, results.Logs, count)
	require.Equal(t, units.CompileLogDropped, results.Logs[count-1].Notice, "the last ones past the total")
	require.NotEmpty(t, results.Logs[0].Text, "the first ones whole")
	require.NoError(t, results.Validate())
	encoded, err := json.Marshal(results)
	require.NoError(t, err)
	_, err = units.DecodeBuildResults(encoded)
	require.NoError(t, err)
}

// A build's outputs past their bytes stop the copy with its error (B123).
func TestABuildsOutputsPastTheirBoundAreRefused(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	_, err := agent.executor.KeepBuild(t.Context(), uuid.New(), buildOutputs(t, "[]", nil), 8)
	require.ErrorIs(t, err, execute.ErrOutputsTooLarge)
}

// A unit's input log is its raw bytes within 1 MiB, none with the notice past it, and empty when
// the binary wrote none (B123).
func TestAUnitsInputLogIsReadWithinItsBound(t *testing.T) {
	t.Parallel()
	read := func(content []byte) ([]byte, string) {
		outputs := t.TempDir()
		if content != nil {
			require.NoError(t, os.WriteFile(filepath.Join(outputs, execute.InputLogName), content, 0o600))
		}
		log, notice, err := execute.ReadInputLog(t.Context(), outputs, filepath.Join(t.TempDir(), "copied"))
		require.NoError(t, err)
		return log, notice
	}
	log, notice := read([]byte("# test log\nopen \xff\n"))
	require.Equal(t, []byte("# test log\nopen \xff\n"), log)
	require.Empty(t, notice)
	log, notice = read(bytes.Repeat([]byte("x"), units.MaximumInputLogBytes+1))
	require.Nil(t, log)
	require.Equal(t, units.NotCachedNotice, notice)
	log, notice = read(nil)
	require.Equal(t, []byte{}, log, "none written: empty, not missing")
	require.Empty(t, notice)
}

// The start removes the binaries and plans of builds the agent no longer holds, and keeps a held
// one's (B120).
func TestTheStartRemovesTheBinariesOfBuildsNoLongerHeld(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	held, gone := uuid.New(), uuid.New()
	for _, build := range []uuid.UUID{held, gone} {
		_, err := agent.executor.KeepBuild(t.Context(), build, buildOutputs(t, "[]", nil), 1<<20)
		require.NoError(t, err)
		_, err = agent.executor.WritePlan(build, units.Plan{Patterns: []string{"./..."}, Candidates: []string{"."}})
		require.NoError(t, err)
	}
	require.NoError(t, agent.executor.RemoveOrphanLogs(func(run uuid.UUID) bool { return run == held }))
	require.DirExists(t, filepath.Join(agent.data, "agent", "runs", held.String(), "bin"))
	plan, err := os.Stat(filepath.Join(agent.data, "agent", "runs", held.String(), "plan.json"))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o444), plan.Mode().Perm(), "the sandbox's user reads it, whatever user the agent runs as")
	require.NoDirExists(t, filepath.Join(agent.data, "agent", "runs", gone.String()))
}

// An input that names its sha256 is checked once placed, by the file the sandbox will see: one whose
// bytes are not those ends the placement with ErrInputChanged (a unit's binary, B123).
func TestAPlacedInputIsCheckedByItsHash(t *testing.T) {
	t.Parallel()
	source := filepath.Join(t.TempDir(), "0.test")
	require.NoError(t, os.WriteFile(source, []byte("a test binary"), 0o555)) //nolint:gosec // G306: executable
	placed := t.TempDir()
	require.NoError(t, execute.PlaceInputs(placed, []execute.Input{{Name: "0.test", Path: source, SHA256: shaOf("a test binary")}}))
	other := t.TempDir()
	err := execute.PlaceInputs(other, []execute.Input{{Name: "0.test", Path: source, SHA256: shaOf("another binary")}})
	require.ErrorIs(t, err, execute.ErrInputChanged)
	require.Contains(t, err.Error(), "0.test")
}

// A placed input whose bytes are not its hash's ends the execution errored before any container,
// its summary naming the input (B123).
func TestAChangedInputIsErroredByName(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	binary := filepath.Join(agent.data, "build", "3.test")
	require.NoError(t, os.MkdirAll(filepath.Dir(binary), 0o750))
	require.NoError(t, os.WriteFile(binary, []byte("a test binary"), 0o555)) //nolint:gosec // G306: executable
	result := agent.executor.Execute(t.Context(), execute.Assignment{
		ID: uuid.New(), Fence: 1, Project: agent.project, Sandbox: uuid.New(), Image: "golang:old", Command: []string{"/opt/builder/inputs/3.test"},
		Timeout: time.Minute, Limits: execute.Limits{CPUs: 1, Memory: 1 << 30, Processes: 64},
		Inputs: []execute.Input{{Name: "3.test", Path: binary, SHA256: shaOf("another binary")}},
	})
	require.Equal(t, model.VerdictErrored, result.Outcome.Verdict)
	require.Equal(t, "the input is not the file its hash names: 3.test", result.Outcome.Summary)
	require.NoError(t, result.Release(t.Context()))
}

// A build's step times are read beside its outputs: they count against no bound, and any of them
// that cannot be read leaves all absent, never zero (B99).
func TestABuildsStepTimesCannotChangeItsEnd(t *testing.T) {
	t.Parallel()
	agent := newCachedAgent(t)
	outputs := buildOutputs(t, "[]", nil)
	var bytes int64
	require.NoError(t, filepath.WalkDir(outputs, func(_ string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		bytes += info.Size()
		return err
	}))
	steps := filepath.Join(outputs, units.StepsName)
	require.NoError(t, os.WriteFile(steps, []byte(`{"list":1000000000}`), 0o600))
	list := time.Second
	require.Equal(t, units.BuildSteps{List: &list}, execute.ReadBuildSteps(outputs), "only what is there")
	_, err := agent.executor.KeepBuild(t.Context(), uuid.New(), outputs, bytes)
	require.NoError(t, err, "the file is past no bound")

	for name, content := range map[string]string{
		"a malformed time": `{"list":1000,"compile":"soon"}`, "a negative one": `{"list":-1}`, "one past a day": `{"compile":90000000000000}`,
		"no JSON": `{`, "too large": `{"list":1}` + strings.Repeat(" ", 5<<10),
	} {
		require.NoError(t, os.WriteFile(steps, []byte(content), 0o600))
		require.Equal(t, units.BuildSteps{}, execute.ReadBuildSteps(outputs), name)
	}
	require.NoError(t, os.Remove(steps))
	require.Equal(t, units.BuildSteps{}, execute.ReadBuildSteps(outputs), "no file")
	require.NoError(t, os.Symlink("report.json", steps))
	require.Equal(t, units.BuildSteps{}, execute.ReadBuildSteps(outputs), "a link")
}
