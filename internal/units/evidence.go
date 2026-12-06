// Package units holds what the leader computes about a run's units from the run's tree alone
// (design B120, B121): the candidate package directories, each package's closure from its import
// clauses, and the tree part of a unit's content key. Nothing of the tree runs: it reads git
// objects and parses Go's import clauses, and no job's report narrows what it computes.
package units

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Outcome is a unit's outcome as its exit status says it (B123): green for 0, red for any other.
type Outcome string

// The outcomes of a unit.
const (
	OutcomeGreen Outcome = "green"
	OutcomeRed   Outcome = "red"
)

// marker is the byte testing writes before each line of its own in test2json mode
// (`-test.v=test2json`): what tells the framework's lines from a test's output. testing escapes
// the marker in a test's own output with escape before it (escapeWriter), so an unescaped marker
// starts a framework line wherever it stands, also right after output that did not end its line.
const (
	marker = '\x16'
	escape = '\x1b'
)

// The parser's bounds: one framework line, the tests open at once and the test results kept. Past
// any of them the evidence is incomplete (B123: the unit runs, its result is not stored); a test's
// own output is read past, never held.
const (
	evidenceLine     = 64 << 10
	maximumOpenTests = 10_000
	maximumResults   = 10_000
)

// TestResult is one test's end as the framework printed it: its name (a subtest's with its
// parent's), PASS, FAIL or SKIP, and its elapsed time.
type TestResult struct {
	Name    string
	Result  string
	Elapsed time.Duration
}

// Evidence is what a unit's run proves (B122, B123): its outcome from the exit status the runner
// reaped, its tests as the framework ended them, and whether the evidence is complete, the one
// condition under which its result and input set may be stored. Reason says what made it
// incomplete.
type Evidence struct {
	Outcome  Outcome
	Complete bool
	Reason   string
	Tests    []TestResult
}

// ReadEvidence reads a unit's test2json-mode stream, its runner-relayed output, with the exit
// status the runner reaped (B122, B123). The evidence is complete only when:
//   - the binary's own bare PASS or FAIL line, framed by the marker, is the last line of the
//     framework (testing.M.Run prints it as its end, before its deferred end flushes the input log),
//     never an event a converter derives from the exit status, which an os.Exit(1) or a log.Fatal
//     in a test would give with the input log lost;
//   - the exit status matches it: PASS with 0, FAIL with 1 (a PASS followed by exit 1, or a FAIL
//     followed by exit 0, a TestMain that exits on its own after m.Run, is no match);
//   - every run of a test that started (`=== RUN`) has its end (`--- PASS`, `--- FAIL` or
//     `--- SKIP`), counted per run, so a test run twice (-test.count) needs both ends;
//   - no bound of the parser was passed.
//
// A test can print the marker itself: forged lines and a raw exit fake only its own binary's
// result, the tree's own code, as in M3 (B122). One window is accepted: M.Run prints FAIL before
// its deferred end flushes the input log, so another goroutine's exit with status 1 between the two
// stores a red under a log that misses its tail, a stale red at worst.
func ReadEvidence(stream io.Reader, exitStatus int) (Evidence, error) {
	evidence := Evidence{Outcome: OutcomeRed}
	if exitStatus == 0 {
		evidence.Outcome = OutcomeGreen
	}
	reading := frameworkLines{open: map[string]int{}}
	if err := reading.read(stream); err != nil {
		return Evidence{}, err
	}
	evidence.Tests = reading.tests
	unended, open := reading.firstOpen()
	switch {
	case reading.cut != "":
		evidence.Reason = reading.cut
	case reading.bare == "":
		evidence.Reason = "no PASS or FAIL line of the binary's own"
	case reading.afterBare:
		evidence.Reason = "a line of the framework after its PASS or FAIL"
	case reading.bare == "PASS" && exitStatus != 0, reading.bare == "FAIL" && exitStatus != 1:
		evidence.Reason = fmt.Sprintf("%s with exit status %d", reading.bare, exitStatus)
	case open:
		evidence.Reason = fmt.Sprintf("test %q started and never ended", unended)
	default:
		evidence.Complete = true
	}
	return evidence, nil
}

// frameworkLines gathers the framework's lines of a stream, holding only the tests open and the
// results within the bounds.
type frameworkLines struct {
	open      map[string]int // the runs of each test started and not yet ended
	opened    int            // the runs open in all
	tests     []TestResult
	bare      string // the last bare PASS or FAIL
	afterBare bool   // a framework line after it
	cut       string // the bound passed, "" when none
	line      []byte // the framework line being read
}

// read scans the stream byte by byte in chunks: an unescaped marker starts a framework line, a
// newline ends it; everything else is a test's output and is not kept.
func (f *frameworkLines) read(stream io.Reader) error {
	chunk := make([]byte, 32<<10)
	framing, escaped := false, false
	for {
		count, err := stream.Read(chunk)
		for _, value := range chunk[:count] {
			switch {
			case framing && value == '\n':
				f.take(f.line)
				framing, f.line = false, f.line[:0]
			case framing:
				if len(f.line) < evidenceLine {
					f.line = append(f.line, value)
				} else if f.cut == "" {
					f.cut = "a line of the framework over the bound"
				}
			case value == marker && !escaped:
				framing = true
			}
			escaped = !framing && value == escape && !escaped
		}
		switch {
		case errors.Is(err, io.EOF):
			if framing {
				f.take(f.line) // the stream's last line, without its newline
			}
			return nil
		case err != nil:
			return fmt.Errorf("units: read a unit's output: %w", err)
		}
	}
}

// take takes one framework line, the marker stripped.
func (f *frameworkLines) take(line []byte) {
	text := string(bytes.TrimRight(line, "\r"))
	if f.bare != "" {
		f.afterBare = true
	}
	switch {
	case text == "PASS" || text == "FAIL":
		f.bare, f.afterBare = text, false
	case strings.HasPrefix(text, "=== RUN"):
		name := strings.TrimSpace(strings.TrimPrefix(text, "=== RUN"))
		if f.opened++; f.opened > maximumOpenTests {
			f.passBound(fmt.Sprintf("over %d tests open at once", maximumOpenTests))
			return
		}
		f.open[name]++
	default:
		for _, result := range []string{"PASS", "FAIL", "SKIP"} {
			if rest, found := strings.CutPrefix(text, "--- "+result+": "); found {
				f.end(result, rest)
			}
		}
	}
}

// end takes a test's end, "<name> (<seconds>s)": one run of it closes, its result is kept.
func (f *frameworkLines) end(result, rest string) {
	name, elapsed := nameAndElapsed(rest)
	if f.open[name] > 0 {
		f.opened--
		if f.open[name]--; f.open[name] == 0 {
			delete(f.open, name)
		}
	}
	if len(f.tests) >= maximumResults {
		f.passBound(fmt.Sprintf("over %d test results", maximumResults))
		return
	}
	f.tests = append(f.tests, TestResult{Name: name, Result: result, Elapsed: elapsed})
}

func (f *frameworkLines) passBound(reason string) {
	if f.cut == "" {
		f.cut = reason
	}
}

// firstOpen answers the first test, in order of name, with a run that never ended.
func (f *frameworkLines) firstOpen() (string, bool) {
	if len(f.open) == 0 {
		return "", false
	}
	names := make([]string, 0, len(f.open))
	for name := range f.open {
		names = append(names, name)
	}
	slices.Sort(names)
	return names[0], true
}

// nameAndElapsed splits "<name> (<seconds>s)".
func nameAndElapsed(rest string) (string, time.Duration) {
	open := strings.LastIndex(rest, " (")
	if open < 0 || !strings.HasSuffix(rest, "s)") {
		return rest, 0
	}
	seconds, err := strconv.ParseFloat(rest[open+2:len(rest)-2], 64)
	if err != nil {
		return rest, 0
	}
	return rest[:open], time.Duration(seconds * float64(time.Second))
}
