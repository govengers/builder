package units_test

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"
	"unicode/utf8"
	"unsafe"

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
		"\x16=== RUN   TestA\n\x16=== RUN   TestB\n\x16--- PASS: TestA (0.00s)\n\x16PASS\n": "runs of tests started and never ended",
		"\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\n\x16=== RUN   TestA\n\x16PASS\n": "runs of tests started and never ended", // a second run (-test.count)
		"\x16=== RUN   TestA\n\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\n\x16PASS\n": "runs of tests started and never ended", // two runs open, one ended: per run
		"\x16=== RUN\n\x16PASS\n": "runs of tests started and never ended",
		"\x16=== RUN   TestA\nout \x1b\x16--- PASS: TestA (0.00s)\n\x16PASS\n":  "runs of tests started and never ended", // an escaped marker is output
		pass + "\x16=== RUN   TestLate\n":                                       "after its PASS or FAIL",
		"\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\nPASS\n":              "no PASS or FAIL line", // unframed: a test's output
		`{"Action":"pass","Test":"TestA"}` + "\n":                               "no PASS or FAIL line", // a converter's event
		"\x16--- PASS: " + strings.Repeat("x", 70<<10) + " (0.00s)\n\x16PASS\n": "over the bound",
	} {
		for _, reader := range readersOf(stream) {
			evidence, err := units.ReadEvidence(reader, 0)
			require.NoError(t, err)
			require.False(t, evidence.Complete, stream[:min(len(stream), 60)])
			require.Contains(t, evidence.Reason, reason)
		}
	}
	// a test's own output line far over the bound is read past
	long := "\x16=== RUN   TestA\n" + strings.Repeat("o", 200<<10) + "\n\x16--- PASS: TestA (0.00s)\n\x16PASS\n"
	evidence, err = units.ReadEvidence(strings.NewReader(long), 0)
	require.NoError(t, err)
	require.True(t, evidence.Complete, evidence.Reason)
}

// peak calls read while a sampler watches the heap, and answers what it returned, the highest heap
// above the start and the bytes allocated across the call: output read past, never held, shows in
// both.
func peak(t *testing.T, read func() (units.Evidence, error)) (units.Evidence, uint64, uint64) {
	t.Helper()
	// runtime/metrics, unlike ReadMemStats, never stops the world: sampling slows nothing down.
	samples := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/allocs:bytes"}}
	runtime.GC()
	metrics.Read(samples)
	heap, allocated := samples[0].Value.Uint64(), samples[1].Value.Uint64()
	var highest atomic.Uint64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		sample := []metrics.Sample{{Name: samples[0].Name}}
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				metrics.Read(sample)
				if now := sample[0].Value.Uint64(); now > heap && now-heap > highest.Load() {
					highest.Store(now - heap)
				}
			}
		}
	}()
	evidence, err := read()
	close(stop)
	<-sampled
	require.NoError(t, err)
	metrics.Read(samples)
	return evidence, highest.Load(), samples[1].Value.Uint64() - allocated
}

// A unit's stream of any size, of any number of tests or of any length of names costs the parser
// bounded memory, at its peak and in all it allocates: output is read past, open runs are held by
// hash, and the results are summarised past their bytes.
func TestTheEvidenceHoldsBoundedMemory(t *testing.T) {
	output := io.MultiReader(strings.NewReader("\x16=== RUN   TestA\n"), io.LimitReader(repeating("output of a test, line after line\n"), 64<<20),
		strings.NewReader("\x16--- PASS: TestA (1.00s)\n\x16PASS\n"))
	evidence, highest, allocated := peak(t, func() (units.Evidence, error) { return units.ReadEvidence(output, 0) })
	require.True(t, evidence.Complete, evidence.Reason)
	require.Less(t, highest, uint64(8<<20), "64 MiB of output: the peak")
	require.Less(t, allocated, uint64(8<<20), "64 MiB of output: read past, never buffered")

	padding := strings.Repeat("n", 60<<10)
	long := &generated{count: 9_999, line: func(buffer []byte, index int) []byte {
		for _, frame := range []string{"\x16=== RUN   ", "\x16--- PASS: "} {
			buffer = fmt.Appendf(append(buffer, frame...), "Test%05d", index)
			buffer = append(buffer, padding...)
			if frame[1] == '-' {
				buffer = append(buffer, " (0.00s)"...)
			}
			buffer = append(buffer, '\n')
		}
		return buffer
	}}
	evidence, highest, allocated = peak(t, func() (units.Evidence, error) { return units.ReadEvidence(long, 0) })
	require.True(t, evidence.Complete, evidence.Reason)
	require.Equal(t, 9_999, evidence.Passed)
	require.True(t, evidence.Tests[0].Truncated)
	require.LessOrEqual(t, len(evidence.Tests[0].Name), 256)
	// each kept result counts with its name as cut, not as printed
	require.Len(t, evidence.Tests, (1<<20)/(int(unsafe.Sizeof(units.TestResult{}))+256))
	require.Less(t, highest, uint64(16<<20), "9 999 tests of 60 KiB names: the peak")
	require.Less(t, allocated, uint64(16<<20), "9 999 tests of 60 KiB names: no line copied whole")

	many := &generated{count: 300_000, line: func(buffer []byte, index int) []byte {
		return fmt.Appendf(buffer, "\x16=== RUN   Test%d\n\x16--- PASS: Test%d (0.00s)\n", index, index)
	}}
	evidence, highest, _ = peak(t, func() (units.Evidence, error) { return units.ReadEvidence(many, 0) })
	require.True(t, evidence.Complete, "past the results' bytes the results are summarised, not incomplete: %s", evidence.Reason)
	require.True(t, evidence.Summarised)
	require.Equal(t, 300_000, evidence.Passed)
	require.Less(t, highest, uint64(16<<20), "300 000 tests: the peak")
}

// A reader that answers neither a byte nor an error, again and again, ends the read with
// io.ErrNoProgress: it never spins. A few such answers between bytes are no error.
func TestAStuckReaderEndsTheRead(t *testing.T) {
	t.Parallel()
	pass := "\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\n\x16PASS\n"
	_, err := readWithin(t, stuck{})
	require.ErrorIs(t, err, io.ErrNoProgress)

	_, err = readWithin(t, &stalling{stream: strings.NewReader(pass), empties: 100})
	require.ErrorIs(t, err, io.ErrNoProgress, "the 100th empty read in a row ends it")

	evidence, err := readWithin(t, &stalling{stream: strings.NewReader(pass), empties: 99})
	require.NoError(t, err)
	require.True(t, evidence.Complete, evidence.Reason)
}

// readWithin reads stream's evidence and fails the test, naming the reason, if the read has not
// returned within 5 s: a parser that spins on a stuck reader fails here, not at go test's timeout.
func readWithin(t *testing.T, stream io.Reader) (units.Evidence, error) {
	t.Helper()
	type read struct {
		evidence units.Evidence
		err      error
	}
	done := make(chan read, 1)
	go func() {
		evidence, err := units.ReadEvidence(stream, 0)
		done <- read{evidence, err}
	}()
	select {
	case result := <-done:
		return result.evidence, result.err
	case <-time.After(5 * time.Second): //nolint:forbidigo // the bound on a read that may never return
		t.Fatal("the read did not return within 5 s: it spins on a reader that gives (0, nil)")
		return units.Evidence{}, nil
	}
}

// stuck reads nothing, and no error, for good.
type stuck struct{}

func (stuck) Read([]byte) (int, error) { return 0, nil }

// stalling answers (0, nil) empties times before each byte of its stream.
type stalling struct {
	stream  io.Reader
	empties int
	empty   int
}

func (s *stalling) Read(buffer []byte) (int, error) {
	if s.empty < s.empties {
		s.empty++
		return 0, nil
	}
	s.empty = 0
	return s.stream.Read(buffer[:1])
}

// A name of the bound's length is kept whole and not marked truncated.
func TestANameOfTheBoundsLengthIsKeptWhole(t *testing.T) {
	t.Parallel()
	name := strings.Repeat("n", 256)
	evidence, err := units.ReadEvidence(strings.NewReader("\x16=== RUN   "+name+"\n\x16--- PASS: "+name+" (0.00s)\n\x16PASS\n"), 0)
	require.NoError(t, err)
	require.True(t, evidence.Complete, evidence.Reason)
	require.False(t, evidence.Tests[0].Truncated)
	require.Equal(t, name, evidence.Tests[0].Name)
}

// A name cut at its bound stays valid UTF-8: a character the cut splits is dropped whole.
func TestATruncatedNameIsValidUTF8(t *testing.T) {
	t.Parallel()
	name := strings.Repeat("n", 255) + "é" + strings.Repeat("n", 10) // é is bytes 255 and 256
	evidence, err := units.ReadEvidence(strings.NewReader("\x16=== RUN   "+name+"\n\x16--- PASS: "+name+" (0.00s)\n\x16PASS\n"), 0)
	require.NoError(t, err)
	require.True(t, evidence.Complete, evidence.Reason)
	require.True(t, evidence.Tests[0].Truncated)
	require.True(t, utf8.ValidString(evidence.Tests[0].Name))
	require.Equal(t, strings.Repeat("n", 255), evidence.Tests[0].Name)
}

// The parser's defensive rules, one stream each: the open runs' bound, the stream's last line
// without its newline, a carriage return before it, an escape that escapes an escape, and runs
// counted per run, so each end closes one.
func TestTheEvidencesDefensiveRules(t *testing.T) {
	t.Parallel()
	var open strings.Builder
	for index := range 100_001 {
		fmt.Fprintf(&open, "\x16=== RUN   Test%d\n", index)
	}
	open.WriteString("\x16PASS\n")
	evidence, err := units.ReadEvidence(strings.NewReader(open.String()), 0)
	require.NoError(t, err)
	require.False(t, evidence.Complete)
	require.Contains(t, evidence.Reason, "open at once")

	for stream, name := range map[string]string{
		"\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\n\x16PASS":                                                     "the last line without its newline",
		"\x16=== RUN   TestA\r\n\x16--- PASS: TestA (0.00s)\r\n\x16PASS\r\n":                                             "carriage returns",
		"\x16=== RUN   TestA\nout \x1b\x1b\x16--- PASS: TestA (0.00s)\n\x16PASS\n":                                       "an escaped escape, then a marker",
		"\x16=== RUN   TestA\n\x16=== RUN   TestA\n\x16--- PASS: TestA (0.00s)\n\x16--- PASS: TestA (0.00s)\n\x16PASS\n": "two runs open at once, both ended",
		"\x16=== RUN   TestA\nout \x1bx\x16--- PASS: TestA (0.00s)\n\x16PASS\n":                                          "an escape, another byte, then a marker",
		"\x16=== RUN   TestA\nout \x1b\x16\x16--- PASS: TestA (0.00s)\n\x16PASS\n":                                       "an escaped marker, then a marker",
	} {
		for _, reader := range readersOf(stream) {
			evidence, err := units.ReadEvidence(reader, 0)
			require.NoError(t, err)
			require.True(t, evidence.Complete, "%s: %s", name, evidence.Reason)
		}
	}
}

// readersOf reads a stream whole and a byte at a time, so that each of its bytes is once a read's
// last and the next one's first: an escape and its marker, a line and its newline in two reads.
func readersOf(stream string) []io.Reader {
	return []io.Reader{strings.NewReader(stream), iotest.OneByteReader(strings.NewReader(stream))}
}

// repeating reads a line again and again.
type repeating string

func (r repeating) Read(buffer []byte) (int, error) {
	for index := range buffer {
		buffer[index] = r[index%len(r)]
	}
	return len(buffer), nil
}

// generated reads count lines, each made into one reused buffer, then the bare PASS line: a stream
// of any size that the test neither holds whole nor allocates per line.
type generated struct {
	count, next int
	line        func(buffer []byte, index int) []byte
	buffer      []byte
	pending     []byte
}

func (g *generated) Read(buffer []byte) (int, error) {
	for len(g.pending) == 0 {
		switch {
		case g.next < g.count:
			g.buffer = g.line(g.buffer[:0], g.next)
		case g.next == g.count:
			g.buffer = append(g.buffer[:0], "\x16PASS\n"...)
		default:
			return 0, io.EOF
		}
		g.pending = g.buffer
		g.next++
	}
	count := copy(buffer, g.pending)
	g.pending = g.pending[count:]
	return count, nil
}
