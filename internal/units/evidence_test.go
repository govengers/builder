package units_test

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/units"
)

// evidenceBinary builds testdata/evidence's test binary once for the test, in the image's way of
// B120: go test -c, its own module, GOWORK off.
func evidenceBinary(t *testing.T) string {
	t.Helper()
	binary := filepath.Join(t.TempDir(), "evidence.test")
	build := exec.CommandContext(t.Context(), "go", "test", "-c", "-buildvcs=false", "-o", binary, ".")
	build.Dir = filepath.Join("testdata", "evidence")
	build.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=", "GOTOOLCHAIN=local")
	output, err := build.CombinedOutput()
	require.NoError(t, err, string(output))
	return binary
}

// run runs one test of the binary as B123's unit job runs it, its output and its error in one
// stream, and answers the stream and the exit status.
func run(t *testing.T, binary, test string, environment ...string) (string, int) {
	t.Helper()
	arguments := []string{"-test.v=test2json", "-test.paniconexit0", "-test.timeout=1s", "-test.run=^" + test + "$"}
	command := exec.CommandContext(t.Context(), binary, arguments...)
	command.Dir = filepath.Join("testdata", "evidence")
	command.Env = append(os.Environ(), environment...)
	output, err := command.CombinedOutput()
	var exited *exec.ExitError
	if errors.As(err, &exited) {
		return string(output), exited.ExitCode()
	}
	require.NoError(t, err)
	return string(output), 0
}

// The evidence of a unit's run (B122, B123): complete only on the binary's own PASS or FAIL line,
// the last of the framework, with the matching exit status and every started test ended; the
// outcome is the exit status, whatever the evidence.
func TestTheEvidenceOfARealBinarysEnd(t *testing.T) {
	t.Parallel()
	binary := evidenceBinary(t)
	cases := []struct {
		test        string
		environment []string
		status      int
		outcome     units.Outcome
		complete    bool
		reason      string
	}{
		{test: "TestPass", status: 0, outcome: units.OutcomeGreen, complete: true},
		{test: "TestSkip", status: 0, outcome: units.OutcomeGreen, complete: true},
		{test: "TestFail", status: 1, outcome: units.OutcomeRed, complete: true},
		{test: "TestLogFatal", status: 1, outcome: units.OutcomeRed, reason: "no PASS or FAIL"},
		{test: "TestExit1", status: 1, outcome: units.OutcomeRed, reason: "no PASS or FAIL"},
		{test: "TestExit0", status: 2, outcome: units.OutcomeRed}, // -test.paniconexit0: a panic, never a green
		{test: "TestPanic", status: 2, outcome: units.OutcomeRed},
		{test: "TestSleep", status: 2, outcome: units.OutcomeRed}, // its timeout's panic
		{test: "TestPass", environment: []string{"EVIDENCE_EXIT_AFTER=1"}, status: 1, outcome: units.OutcomeRed, reason: "PASS with exit status 1"},
		{test: "TestFail", environment: []string{"EVIDENCE_EXIT_AFTER=0"}, status: 0, outcome: units.OutcomeGreen, reason: "FAIL with exit status 0"},
		{test: "TestGlued", status: 0, outcome: units.OutcomeGreen, complete: true}, // its --- PASS follows the output on the same line
		{test: "TestRawExit", status: 0, outcome: units.OutcomeGreen, reason: "no PASS or FAIL"},
		{test: "TestForged", status: 0, outcome: units.OutcomeGreen, complete: true}, // accepted: it fakes only its own binary's result
	}
	for _, testCase := range cases {
		name := testCase.test + strings.Join(testCase.environment, "")
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stream, status := run(t, binary, testCase.test, testCase.environment...)
			require.Equal(t, testCase.status, status, stream)
			evidence, err := units.ReadEvidence(strings.NewReader(stream), status)
			require.NoError(t, err)
			require.Equal(t, testCase.outcome, evidence.Outcome)
			require.Equal(t, testCase.complete, evidence.Complete, "%s\n%s", evidence.Reason, stream)
			if testCase.reason != "" {
				require.Contains(t, evidence.Reason, testCase.reason)
			}
		})
	}
}

// The parser's own rules, on streams written by hand: a started test without its end, a framework
// line after the bare one, a converter's derived event that is no bare line, and the tests' ends.
func TestTheEvidenceRules(t *testing.T) {
	t.Parallel()
	const pass = "\x16=== RUN   TestA\n\x16--- PASS: TestA (0.25s)\n\x16PASS\n"
	evidence, err := units.ReadEvidence(strings.NewReader(pass), 0)
	require.NoError(t, err)
	require.True(t, evidence.Complete)
	require.Equal(t, []units.TestResult{{Name: "TestA", Result: "PASS", Elapsed: 250_000_000}}, evidence.Tests)

	for stream, reason := range map[string]string{
		"\x16=== RUN   TestA\n\x16=== RUN   TestB\n\x16--- PASS: TestA (0.00s)\n\x16PASS\n": `test "TestB" started and never ended`,
		"\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\n\x16=== RUN   TestA\n\x16PASS\n": `test "TestA" started and never ended`, // a second run (-test.count)
		"\x16=== RUN\n\x16PASS\n": `test "" started and never ended`,
		"\x16=== RUN   TestA\nout \x1b\x16--- PASS: TestA (0.00s)\n\x16PASS\n":  `test "TestA" started and never ended`, // an escaped marker is output
		pass + "\x16=== RUN   TestLate\n":                                       "after its PASS or FAIL",
		"\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\nPASS\n":              "no PASS or FAIL line", // unframed: a test's output
		`{"Action":"pass","Test":"TestA"}` + "\n":                               "no PASS or FAIL line", // a converter's event
		"\x16--- PASS: " + strings.Repeat("x", 70<<10) + " (0.00s)\n\x16PASS\n": "over the bound",
	} {
		evidence, err := units.ReadEvidence(strings.NewReader(stream), 0)
		require.NoError(t, err)
		require.False(t, evidence.Complete, stream[:min(len(stream), 60)])
		require.Contains(t, evidence.Reason, reason)
	}
	// a test's own output line far over the bound is read past
	long := "\x16=== RUN   TestA\n" + strings.Repeat("o", 200<<10) + "\n\x16--- PASS: TestA (0.00s)\n\x16PASS\n"
	evidence, err = units.ReadEvidence(strings.NewReader(long), 0)
	require.NoError(t, err)
	require.True(t, evidence.Complete, evidence.Reason)
}

// A unit's stream of any size, or of any number of tests, costs the parser bounded memory: output
// is read past and the open tests and results are capped, past which the evidence is incomplete.
func TestTheEvidenceHoldsBoundedMemory(t *testing.T) {
	heap := func(stream io.Reader) (units.Evidence, int64) {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		evidence, err := units.ReadEvidence(stream, 0)
		require.NoError(t, err)
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		return evidence, int64(after.HeapAlloc) - int64(before.HeapAlloc) //nolint:gosec // G115: heap sizes far below 2^63
	}
	output := io.MultiReader(strings.NewReader("\x16=== RUN   TestA\n"), io.LimitReader(repeating("output of a test, line after line\n"), 64<<20),
		strings.NewReader("\x16--- PASS: TestA (1.00s)\n\x16PASS\n"))
	evidence, held := heap(output)
	require.True(t, evidence.Complete, evidence.Reason)
	require.Less(t, held, int64(4<<20), "64 MiB of output read past")

	var many strings.Builder
	for index := range 300_000 {
		fmt.Fprintf(&many, "\x16=== RUN   Test%d\n\x16--- PASS: Test%d (0.00s)\n", index, index)
	}
	many.WriteString("\x16PASS\n")
	forged := many.String()
	many.Reset()
	evidence, held = heap(strings.NewReader(forged))
	require.False(t, evidence.Complete)
	require.Contains(t, evidence.Reason, "test results")
	require.Len(t, evidence.Tests, 10_000)
	require.Less(t, held, int64(8<<20), "300 000 tests, at most 10 000 results kept")
}

// repeating reads a line again and again.
type repeating string

func (r repeating) Read(buffer []byte) (int, error) {
	for index := range buffer {
		buffer[index] = r[index%len(r)]
	}
	return len(buffer), nil
}
