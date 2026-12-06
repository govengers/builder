// Package units holds what the leader computes about a run's units from the run's tree alone
// (design B120, B121): the candidate package directories, each package's closure from its import
// clauses, and the tree part of a unit's content key. Nothing of the tree runs: it reads git
// objects and parses Go's import clauses, and no job's report narrows what it computes.
package units

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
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
// (`-test.v=test2json`): what tells the framework's lines from a test's output.
const marker = '\x16'

// evidenceLine bounds one line of the stream the parser looks at; a longer line of a test's own
// output is read past, and a framework line longer than it leaves the evidence incomplete.
const evidenceLine = 64 << 10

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
//   - the exit status matches it: PASS with 0, FAIL with 1 (a PASS followed by exit 1, a TestMain
//     that exits after m.Run, is no match);
//   - every test that started (`=== RUN`) has its end (`--- PASS`, `--- FAIL` or `--- SKIP`).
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
	reading := frameworkLines{started: map[string]bool{}, ended: map[string]bool{}}
	if err := reading.read(bufio.NewReaderSize(stream, evidenceLine)); err != nil {
		return Evidence{}, err
	}
	evidence.Tests = reading.tests
	switch {
	case reading.cut:
		evidence.Reason = "a line of the framework over the bound"
	case reading.bare == "":
		evidence.Reason = "no PASS or FAIL line of the binary's own"
	case reading.afterBare:
		evidence.Reason = "a line of the framework after its PASS or FAIL"
	case reading.bare == "PASS" && exitStatus != 0, reading.bare == "FAIL" && exitStatus != 1:
		evidence.Reason = fmt.Sprintf("%s with exit status %d", reading.bare, exitStatus)
	case reading.unended() != "":
		evidence.Reason = "test " + reading.unended() + " started and never ended"
	default:
		evidence.Complete = true
	}
	return evidence, nil
}

// frameworkLines gathers the framework's lines of a stream.
type frameworkLines struct {
	started, ended map[string]bool
	order          []string // the started tests in order
	tests          []TestResult
	bare           string // the last bare PASS or FAIL
	afterBare      bool   // a framework line after it
	cut            bool   // a framework line over the bound
}

func (f *frameworkLines) read(reader *bufio.Reader) error {
	for {
		line, err := reader.ReadSlice('\n')
		framework := len(line) > 0 && line[0] == marker
		if errors.Is(err, bufio.ErrBufferFull) {
			f.cut = f.cut || framework
			for errors.Is(err, bufio.ErrBufferFull) { // read past the rest of the line
				_, err = reader.ReadSlice('\n')
			}
		} else if framework {
			f.line(string(bytes.TrimRight(line[1:], "\r\n")))
		}
		switch {
		case errors.Is(err, io.EOF):
			return nil
		case err != nil:
			return fmt.Errorf("units: read a unit's output: %w", err)
		}
	}
}

// line takes one framework line, the marker stripped.
func (f *frameworkLines) line(text string) {
	if f.bare != "" {
		f.afterBare = true
	}
	switch {
	case text == "PASS" || text == "FAIL":
		f.bare, f.afterBare = text, false
	case strings.HasPrefix(text, "=== RUN"):
		name := strings.TrimSpace(strings.TrimPrefix(text, "=== RUN"))
		if !f.started[name] {
			f.started[name] = true
			f.order = append(f.order, name)
		}
	default:
		for _, result := range []string{"PASS", "FAIL", "SKIP"} {
			if rest, found := strings.CutPrefix(text, "--- "+result+": "); found {
				name, elapsed := nameAndElapsed(rest)
				f.ended[name] = true
				f.tests = append(f.tests, TestResult{Name: name, Result: result, Elapsed: elapsed})
			}
		}
	}
}

// unended answers the first started test without its end, "" when every one ended.
func (f *frameworkLines) unended() string {
	for _, name := range f.order {
		if !f.ended[name] {
			return name
		}
	}
	return ""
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
