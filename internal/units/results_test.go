package units_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

func sha(character string) string { return strings.Repeat(character, 64) }

// A build's results carry the job's report as it wrote it, the binaries the agent hashed and the
// compile logs as any bytes, and decode to what was sent (B120).
func TestABuildsResultsTravelWhole(t *testing.T) {
	t.Parallel()
	sent := units.BuildResults{
		Report:   json.RawMessage(`[{"directory":".","importPath":"example.com/m","state":"compiled","tests":true,"binary":0}]`),
		Binaries: []units.BuiltBinary{{Index: 0, SHA256: sha("a"), Bytes: 1 << 20}},
		Logs:     []units.CompileLog{{Index: 1, Text: []byte("not UTF-8: \xff\xfe")}, {Index: 2, Notice: units.CompileLogDropped}},
	}
	encoded, err := json.Marshal(sent)
	require.NoError(t, err)
	decoded, err := units.DecodeBuildResults(encoded)
	require.NoError(t, err)
	require.Equal(t, sent, decoded, "a log's bytes survive, whatever they are")

	missing, err := units.DecodeBuildResults([]byte(`{"report":null,"binaries":[],"logs":[]}`))
	require.NoError(t, err, "a build that wrote no report")
	require.JSONEq(t, "null", string(missing.Report), "null stays null: Check reads it as no report")
}

// A build's results are refused when a binary or log is named twice or without what it needs, a log
// passes its cut or the logs their total, or the JSON is not theirs (B120).
func TestMalformedBuildResultsAreRefused(t *testing.T) {
	t.Parallel()
	kept := bytes.Repeat([]byte("x"), 2*units.CompileLogPart)
	manyLogs := make([]units.CompileLog, 0, units.CompileLogsBytes/len(kept)+1)
	for index := range cap(manyLogs) {
		manyLogs = append(manyLogs, units.CompileLog{Index: index, Text: kept})
	}
	for name, results := range map[string]units.BuildResults{
		"a binary twice":         {Binaries: []units.BuiltBinary{{Index: 0, SHA256: sha("a"), Bytes: 1}, {Index: 0, SHA256: sha("b"), Bytes: 1}}},
		"a binary below 0":       {Binaries: []units.BuiltBinary{{Index: -1, SHA256: sha("a"), Bytes: 1}}},
		"a binary's bad sha256":  {Binaries: []units.BuiltBinary{{Index: 0, SHA256: sha("A"), Bytes: 1}}},
		"a binary without bytes": {Binaries: []units.BuiltBinary{{Index: 0, SHA256: sha("a")}}},
		"a log twice":            {Logs: []units.CompileLog{{Index: 0, Text: []byte("a")}, {Index: 0, Text: []byte("b")}}},
		"an empty log":           {Logs: []units.CompileLog{{Index: 0}}},
		"a log past its cut":     {Logs: []units.CompileLog{{Index: 0, Text: bytes.Repeat([]byte("x"), 3*units.CompileLogPart)}}},
		"a log and its notice":   {Logs: []units.CompileLog{{Index: 0, Text: []byte("a"), Notice: units.CompileLogDropped}}},
		"another notice":         {Logs: []units.CompileLog{{Index: 0, Notice: "gone"}}},
		"logs past their total":  {Logs: manyLogs},
	} {
		encoded, err := json.Marshal(results)
		require.NoError(t, err)
		_, err = units.DecodeBuildResults(encoded)
		require.ErrorIs(t, err, units.ErrResults, name)
	}
	for name, encoded := range map[string]string{
		"an unknown field": `{"report":null,"binaries":[],"logs":[],"extra":1}`,
		"trailing data":    `{"report":null,"binaries":[],"logs":[]} {}`,
		"not an object":    `[]`,
	} {
		_, err := units.DecodeBuildResults([]byte(encoded))
		require.ErrorIs(t, err, units.ErrResults, name)
	}
}

// A compile log keeps its first and last 8 KiB, and a short one stays whole (B120).
func TestACompileLogIsCutToItsHeadAndTail(t *testing.T) {
	t.Parallel()
	short := bytes.Repeat([]byte("s"), 2*units.CompileLogPart)
	require.Equal(t, short, units.CutCompileLog(short))
	long := append(append(bytes.Repeat([]byte("h"), units.CompileLogPart), bytes.Repeat([]byte("m"), 100)...), bytes.Repeat([]byte("t"), units.CompileLogPart)...)
	cut := units.CutCompileLog(long)
	require.True(t, bytes.HasPrefix(cut, bytes.Repeat([]byte("h"), units.CompileLogPart)))
	require.True(t, bytes.HasSuffix(cut, bytes.Repeat([]byte("t"), units.CompileLogPart)))
	require.NotContains(t, string(cut), "mm", "the middle is cut")
	require.NoError(t, units.BuildResults{Logs: []units.CompileLog{{Index: 0, Text: cut}}}.Validate(), "a cut log fits its bound")
}

func unitResults() units.UnitRunResults {
	return units.UnitRunResults{
		ExitStatus: 1,
		Evidence: units.Evidence{
			Outcome: units.OutcomeRed, Complete: true, Passed: 1, Failed: 1,
			Tests: []units.TestResult{{Name: "TestA", Result: "PASS", Elapsed: time.Millisecond}, {Name: "TestB", Result: "FAIL"}},
		},
		InputLog: []byte("# test log\nopen /workspace/\xff\n"),
	}
}

// A unit's results carry its exit status, its evidence and its raw input log as any bytes, and
// decode to what was sent; a test's name is display detail, its invalid UTF-8 written as U+FFFD
// (B123).
func TestAUnitsResultsTravelWhole(t *testing.T) {
	t.Parallel()
	sent := unitResults()
	encoded, err := json.Marshal(sent)
	require.NoError(t, err)
	decoded, err := units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)
	require.Equal(t, sent, decoded, "the input log's bytes survive")

	sent.Evidence.Tests[0].Name = "TestA/\xff"
	encoded, err = json.Marshal(sent)
	require.NoError(t, err)
	decoded, err = units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)
	require.Equal(t, "TestA/�", decoded.Evidence.Tests[0].Name)

	empty := unitResults()
	empty.InputLog = []byte{}
	encoded, err = json.Marshal(empty)
	require.NoError(t, err)
	decoded, err = units.DecodeUnitRunResults(encoded)
	require.NoError(t, err, "a test that read nothing has an empty log, not none")
	require.NotNil(t, decoded.InputLog)
}

// A unit's results are refused when the evidence's outcome is not the exit status's, a count or
// test is what no evidence answers, or the input log passes its bound or is missing without its
// notice (B123).
func TestMalformedUnitResultsAreRefused(t *testing.T) {
	t.Parallel()
	for name, shape := range map[string]func(*units.UnitRunResults){
		"green with exit 1":         func(r *units.UnitRunResults) { r.Evidence.Outcome = units.OutcomeGreen },
		"red with exit 0":           func(r *units.UnitRunResults) { r.ExitStatus = 0 },
		"an exit below 0":           func(r *units.UnitRunResults) { r.ExitStatus = -1 },
		"a count below 0":           func(r *units.UnitRunResults) { r.Evidence.Skipped = -1 },
		"another result":            func(r *units.UnitRunResults) { r.Evidence.Tests[0].Result = "OK" },
		"a name past 256 bytes":     func(r *units.UnitRunResults) { r.Evidence.Tests[0].Name = strings.Repeat("n", 257) },
		"a log past 1 MiB":          func(r *units.UnitRunResults) { r.InputLog = make([]byte, units.MaximumInputLogBytes+1) },
		"no log without its notice": func(r *units.UnitRunResults) { r.InputLog = nil },
		"a log with the notice":     func(r *units.UnitRunResults) { r.Notice = units.NotCachedNotice },
	} {
		results := unitResults()
		shape(&results)
		encoded, err := json.Marshal(results)
		require.NoError(t, err)
		_, err = units.DecodeUnitRunResults(encoded)
		require.ErrorIs(t, err, units.ErrResults, name)
	}
	notCached := unitResults()
	notCached.InputLog, notCached.Notice = nil, units.NotCachedNotice
	encoded, err := json.Marshal(notCached)
	require.NoError(t, err)
	_, err = units.DecodeUnitRunResults(encoded)
	require.NoError(t, err, "past the bound: no log, the notice")
}

// A unit's results fit their frame however its tests are named: past the bound its tests' detail is
// summarised, the failed ones kept first, while the exit status, the counts and the whole input
// log stay (B123). The worst case is names of 256 `<`, each six bytes in JSON: 4 000 of them are
// twice the frame's bound before the input log.
func TestAUnitsResultsFitTheirFrame(t *testing.T) {
	t.Parallel()
	tests := make([]units.TestResult, 4_000)
	for index := range tests {
		tests[index] = units.TestResult{Name: strings.Repeat("<", 250) + strconv.Itoa(index), Result: "PASS", Elapsed: time.Millisecond}
	}
	tests[3_999].Result = "FAIL"
	results := units.UnitRunResults{
		ExitStatus: 1,
		Evidence:   units.Evidence{Outcome: units.OutcomeRed, Complete: true, Passed: 3_999, Failed: 1, Tests: tests},
		InputLog:   bytes.Repeat([]byte("\xff"), units.MaximumInputLogBytes),
	}
	encoded, err := units.EncodeUnitRunResults(results)
	require.NoError(t, err)
	require.LessOrEqual(t, units.FrameBytes(encoded), units.MaximumResultsBytes)
	decoded, err := units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)
	require.True(t, decoded.Evidence.Summarised)
	require.Equal(t, 3_999, decoded.Evidence.Passed, "the counts stay whole")
	require.Equal(t, "FAIL", decoded.Evidence.Tests[0].Result, "the failed test kept first")
	require.Greater(t, len(decoded.Evidence.Tests), 100)
	require.Len(t, decoded.InputLog, units.MaximumInputLogBytes, "the input log is mandatory")

	small := unitResults()
	encoded, err = units.EncodeUnitRunResults(small)
	require.NoError(t, err)
	decoded, err = units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)
	require.False(t, decoded.Evidence.Summarised, "what fits stays whole")
	require.Equal(t, small, decoded)
}

// A build's results fit their frame at the plan's bounds: 2 500 candidates of 256 bytes, every one
// compiled with a binary, a module path of 256 bytes, and every one with a compile log: the logs
// past the room left travel as their notice alone (B120).
func TestABuildsResultsFitTheirFrameAtThePlansBounds(t *testing.T) {
	t.Parallel()
	module := strings.Repeat("m", 256)
	entries := make([]units.ReportEntry, units.MaximumCandidates)
	results := units.BuildResults{}
	for index := range entries {
		directory := fmt.Sprintf("%0*d", units.MaximumCandidateBytes, index)
		binary := index
		entries[index] = units.ReportEntry{Directory: directory, ImportPath: module + "/" + directory, State: units.StateCompiled, Tests: true, Binary: &binary}
		results.Binaries = append(results.Binaries, units.BuiltBinary{Index: index, SHA256: sha("a"), Bytes: 1 << 30})
		results.Logs = append(results.Logs, units.CompileLog{Index: index, Text: bytes.Repeat([]byte("<"), 2*units.CompileLogPart)})
	}
	report, err := json.Marshal(entries)
	require.NoError(t, err)
	results.Report = report
	encoded, err := units.EncodeBuildResults(results)
	require.NoError(t, err)
	require.LessOrEqual(t, units.FrameBytes(encoded), units.MaximumResultsBytes)
	decoded, err := units.DecodeBuildResults(encoded)
	require.NoError(t, err)
	require.Len(t, decoded.Binaries, units.MaximumCandidates, "every binary stays")
	require.Equal(t, units.CompileLogDropped, decoded.Logs[len(decoded.Logs)-1].Notice, "the later logs go first")
	require.NotEmpty(t, decoded.Logs[0].Text, "the earlier ones while room is left")
}

// A plan past its bounds is refused: more than 2 500 candidates, a candidate over 256 bytes, or one
// JSON would escape (B120).
func TestAPlanPastItsBoundsIsRefused(t *testing.T) {
	t.Parallel()
	candidates := make([]string, units.MaximumCandidates+1)
	for index := range candidates {
		candidates[index] = "p" + strconv.Itoa(index)
	}
	require.ErrorIs(t, units.Plan{Patterns: []string{"./..."}, Candidates: candidates}.Validate(), units.ErrPlanTooLarge)
	require.NoError(t, units.Plan{Patterns: []string{"./..."}, Candidates: candidates[:units.MaximumCandidates]}.Validate())
	for _, candidate := range []string{strings.Repeat("d", units.MaximumCandidateBytes+1), "a<b", "a&b", "a\"b", "a\\b", "a b", "a\xffb"} {
		require.ErrorIs(t, units.Plan{Patterns: []string{"./..."}, Candidates: []string{candidate}}.Validate(), units.ErrPlanTooLarge, "%q", candidate)
	}
	require.NoError(t, units.Plan{Patterns: []string{"./..."}, Candidates: []string{"ünï/" + strings.Repeat("d", 200)}}.Validate(), "unicode JSON writes as itself")
}

// A build's logs travel within their 1 MiB total even when the frame would take more: 100 logs of
// 16 KiB, 1.6 MiB, encode to results the leader takes, the later logs as their notice (B120).
func TestABuildsLogsKeepTheirTotalWhateverTheFrameTakes(t *testing.T) {
	t.Parallel()
	results := units.BuildResults{Report: json.RawMessage("[]"), Binaries: []units.BuiltBinary{}}
	for index := range 100 {
		results.Logs = append(results.Logs, units.CompileLog{Index: index, Text: bytes.Repeat([]byte("l"), 2*units.CompileLogPart)})
	}
	encoded, err := units.EncodeBuildResults(results)
	require.NoError(t, err)
	decoded, err := units.DecodeBuildResults(encoded)
	require.NoError(t, err, "what the agent encodes the leader takes")
	total := 0
	for _, log := range decoded.Logs {
		total += len(log.Text)
	}
	require.LessOrEqual(t, total, units.CompileLogsBytes)
	require.Equal(t, units.CompileLogDropped, decoded.Logs[99].Notice)
	require.NotEmpty(t, decoded.Logs[0].Text)
}

// Results the leader would refuse are no frame: the Encode functions answer an error instead.
func TestEncodedResultsAreOnlyWhatTheLeaderTakes(t *testing.T) {
	t.Parallel()
	refused := unitResults()
	refused.Evidence.Outcome = units.OutcomeGreen // with exit status 1
	_, err := units.EncodeUnitRunResults(refused)
	require.ErrorIs(t, err, units.ErrResults)
	_, err = units.EncodeBuildResults(units.BuildResults{Report: json.RawMessage("null"), Binaries: []units.BuiltBinary{{Index: -1, SHA256: sha("a"), Bytes: 1}}})
	require.ErrorIs(t, err, units.ErrResults)
}

// The budget is the frame's bound less 64 KiB of headroom for its envelope: results of exactly the
// budget travel whole, one byte more and their tests are summarised (B123).
func TestAUnitsResultsAtTheBudgetsEdge(t *testing.T) {
	t.Parallel()
	require.Equal(t, units.MaximumResultsBytes-64<<10, units.ResultsBudget)
	sized := func(reason int) units.UnitRunResults {
		results := unitResults()
		results.InputLog = bytes.Repeat([]byte("i"), units.MaximumInputLogBytes)
		results.Evidence.Reason = strings.Repeat("r", reason)
		return results
	}
	base, err := json.Marshal(sized(0))
	require.NoError(t, err)
	atBudget := sized(units.ResultsBudget - units.FrameBytes(base))
	encoded, err := units.EncodeUnitRunResults(atBudget)
	require.NoError(t, err)
	require.Equal(t, units.ResultsBudget, units.FrameBytes(encoded))
	decoded, err := units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)
	require.False(t, decoded.Evidence.Summarised, "at the budget: whole")

	past := sized(units.ResultsBudget - units.FrameBytes(base) + 1)
	encoded, err = units.EncodeUnitRunResults(past)
	require.NoError(t, err)
	decoded, err = units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)
	require.True(t, decoded.Evidence.Summarised, "one byte past: summarised")
}

// An exit status that is missing or null decodes as 0, a green unit: results without one are
// refused (B123).
func TestUnitResultsWithoutAnExitStatusAreRefused(t *testing.T) {
	t.Parallel()
	passed := unitResults()
	passed.ExitStatus, passed.Evidence.Outcome = 0, units.OutcomeGreen
	encoded, err := json.Marshal(passed)
	require.NoError(t, err)
	_, err = units.DecodeUnitRunResults(encoded)
	require.NoError(t, err)

	for name, replacement := range map[string]string{"missing": ``, "null": `"exitStatus":null,`} {
		without := strings.Replace(string(encoded), `"exitStatus":0,`, replacement, 1)
		require.NotEqual(t, string(encoded), without, name)
		_, err = units.DecodeUnitRunResults([]byte(without))
		require.ErrorIs(t, err, units.ErrResults, name)
	}
}
