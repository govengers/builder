package units

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"
	"unsafe"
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

// The parser's bounds, in bytes as well as entries: one framework line; the runs open at once,
// each held as a fixed-size hash of its name, past which the evidence is incomplete (B123: the unit
// runs, its result is not stored); the bytes of one result's name, and of all results, each
// counted with its name, past which the results are summarised (their counts kept, the detail
// dropped), as B123 allows for optional detail. A test's own output is read past, never held.
const (
	evidenceLine       = 64 << 10
	maximumOpenRuns    = 100_000
	maximumNameBytes   = 256
	maximumResultBytes = 1 << 20
)

// maximumEmptyReads is how many reads in a row may give neither a byte nor an error before the
// stream counts as stuck, as bufio counts them: a reader that answers (0, nil) for good never
// spins the parser.
const maximumEmptyReads = 100

// resultSize is a kept result's bytes beside its name's.
var resultSize = int(unsafe.Sizeof(TestResult{}))

// runPrefix starts the framework line of a test's run.
var runPrefix = []byte("=== RUN")

// TestResult is one test's end as the framework printed it: its name (a subtest's with its
// parent's), at most 256 bytes of it with Truncated set past them, PASS, FAIL or SKIP, and its
// elapsed time. In a unit's results the name is display detail: JSON writes its invalid UTF-8 as
// U+FFFD (B123).
type TestResult struct {
	Name      string        `json:"name"`
	Truncated bool          `json:"truncated"`
	Result    string        `json:"result"`
	Elapsed   time.Duration `json:"elapsedNanoseconds"`
}

// Evidence is what a unit's run proves (B122, B123): its outcome from the exit status the runner
// reaped, its tests' counts and, within their bound, each test's end, and whether the evidence is
// complete, the one condition under which its result and input set may be stored. Reason says what
// made it incomplete; Summarised says the per-test detail was dropped past its bound.
type Evidence struct {
	Outcome    Outcome      `json:"outcome"`
	Complete   bool         `json:"complete"`
	Reason     string       `json:"reason"`
	Passed     int          `json:"passed"`
	Failed     int          `json:"failed"`
	Skipped    int          `json:"skipped"`
	Tests      []TestResult `json:"tests"`
	Summarised bool         `json:"summarised"`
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
//     `--- SKIP`), counted per run, so a test run twice (-test.count) needs both ends; a run is
//     held by the first 16 bytes of its name's sha256 with the name's length, which a forged stream
//     cannot aim a collision at;
//   - neither the framework line's nor the open runs' bound was passed.
//
// A test can print the marker itself: forged lines and a raw exit fake only its own binary's
// result, the tree's own code, as in M3 (B122). One window is accepted: M.Run prints FAIL before
// its deferred end flushes the input log, so another goroutine's exit with status 1 between the two
// stores a red under a log that misses its tail, a stale red at worst.
func ReadEvidence(stream io.Reader, exitStatus int) (Evidence, error) {
	read, err := ReadStream(stream)
	if err != nil {
		return Evidence{}, err
	}
	return read.Evidence(exitStatus), nil
}

// Stream is a unit's test2json-mode stream as read to its end, waiting for the exit status the
// runner reaps (an agent reads the stream while the binary runs, ReadEvidence's two halves).
type Stream struct {
	reading frameworkLines
}

// ReadStream reads a unit's stream to its end.
func ReadStream(stream io.Reader) (*Stream, error) {
	read := &Stream{reading: frameworkLines{open: map[runKey]int{}}}
	if err := read.reading.read(stream); err != nil {
		return nil, err
	}
	return read, nil
}

// Evidence is the stream's evidence with the exit status the runner reaped, as ReadEvidence says.
func (s *Stream) Evidence(exitStatus int) Evidence {
	evidence := Evidence{Outcome: OutcomeRed}
	if exitStatus == 0 {
		evidence.Outcome = OutcomeGreen
	}
	reading := s.reading
	evidence.Tests, evidence.Summarised = reading.tests, reading.summarised
	evidence.Passed, evidence.Failed, evidence.Skipped = reading.counts["PASS"], reading.counts["FAIL"], reading.counts["SKIP"]
	switch {
	case reading.cut != "":
		evidence.Reason = reading.cut
	case reading.bare == "":
		evidence.Reason = "no PASS or FAIL line of the binary's own"
	case reading.afterBare:
		evidence.Reason = "a line of the framework after its PASS or FAIL"
	case reading.bare == "PASS" && exitStatus != 0, reading.bare == "FAIL" && exitStatus != 1:
		evidence.Reason = fmt.Sprintf("%s with exit status %d", reading.bare, exitStatus)
	case reading.opened > 0:
		evidence.Reason = fmt.Sprintf("%d runs of tests started and never ended", reading.opened)
	default:
		evidence.Complete = true
	}
	return evidence
}

// runKey holds a test's name in fixed size: the first 16 bytes of its sha256 and its length.
type runKey struct {
	hash   [16]byte
	length int
}

func keyOf(name []byte) runKey {
	sum := sha256.Sum256(name)
	key := runKey{length: len(name)}
	copy(key.hash[:], sum[:16])
	return key
}

// frameworkLines gathers the framework's lines of a stream, holding the open runs by hash and the
// results within their bytes.
type frameworkLines struct {
	open        map[runKey]int // the runs of each test started and not yet ended
	opened      int            // the runs open in all
	counts      map[string]int // the ends by result
	tests       []TestResult
	resultBytes int  // the bytes of the results, each with its name
	summarised  bool // the results' bound was passed: counts only from then on
	bare        string
	afterBare   bool   // a framework line after the bare PASS or FAIL
	cut         string // the bound passed that leaves the evidence incomplete, "" when none
	line        []byte // the framework line being read
	framing     bool   // within a framework line
	escaped     bool   // the output so far ends in an odd run of escapes
}

// read scans the stream in chunks, and fails on a stream that gives neither bytes nor an error
// maximumEmptyReads times in a row.
func (f *frameworkLines) read(stream io.Reader) error {
	chunk := make([]byte, 32<<10)
	empty := 0 // the reads in a row that gave neither bytes nor an error
	for {
		count, err := stream.Read(chunk)
		if count > 0 || err != nil {
			empty = 0
		} else if empty++; empty == maximumEmptyReads {
			return fmt.Errorf("units: read a unit's output: %w", io.ErrNoProgress)
		}
		f.scan(chunk[:count])
		switch {
		case errors.Is(err, io.EOF):
			if f.framing {
				f.take(f.line) // the stream's last line, without its newline
			}
			return nil
		case err != nil:
			return fmt.Errorf("units: read a unit's output: %w", err)
		}
	}
}

// scan takes one chunk: an unescaped marker starts a framework line, a newline ends it; everything
// else is a test's output and is not kept. It jumps to the next marker or newline rather than
// looking at each byte, and tells an escaped marker by the escapes right before it.
func (f *frameworkLines) scan(rest []byte) {
	for len(rest) > 0 {
		if f.framing {
			end := bytes.IndexByte(rest, '\n')
			if end < 0 {
				f.extend(rest)
				return
			}
			f.extend(rest[:end])
			f.take(f.line)
			f.framing, f.line, rest = false, f.line[:0], rest[end+1:]
			continue
		}
		next := bytes.IndexByte(rest, marker)
		if next < 0 {
			f.escaped = escapedAfter(f.escaped, rest)
			return
		}
		f.framing, f.escaped, rest = !escapedAfter(f.escaped, rest[:next]), false, rest[next+1:]
	}
}

// escapedAfter says whether output ends in an odd run of escapes, given whether the output before
// it did: testing escapes a marker in a test's output with one escape, and an escape with another.
func escapedAfter(before bool, output []byte) bool {
	run := len(output) - len(bytes.TrimRight(output, string(escape)))
	if run == len(output) {
		return before != (run%2 == 1)
	}
	return run%2 == 1
}

// extend adds a part of a framework line within its bound.
func (f *frameworkLines) extend(part []byte) {
	if room := evidenceLine - len(f.line); len(part) > room {
		f.line = append(f.line, part[:max(room, 0)]...)
		f.passBound("a line of the framework over the bound")
		return
	}
	f.line = append(f.line, part...)
}

// take takes one framework line, the marker stripped. It works on the line's bytes: only a kept
// result's name is copied out of it.
func (f *frameworkLines) take(line []byte) {
	text := bytes.TrimRight(line, "\r")
	if f.bare != "" {
		f.afterBare = true
	}
	switch {
	case string(text) == "PASS" || string(text) == "FAIL":
		f.bare, f.afterBare = string(text), false
	case bytes.HasPrefix(text, runPrefix):
		name := bytes.TrimSpace(text[len(runPrefix):])
		if f.opened++; f.opened > maximumOpenRuns {
			f.passBound(fmt.Sprintf("over %d runs of tests open at once", maximumOpenRuns))
			return
		}
		f.open[keyOf(name)]++
	default:
		for _, result := range []string{"PASS", "FAIL", "SKIP"} {
			if rest, found := bytes.CutPrefix(text, []byte("--- "+result+": ")); found {
				f.end(result, rest)
			}
		}
	}
}

// end takes a test's end, "<name> (<seconds>s)": one run of it closes, it is counted, and its
// result kept while the results' bytes allow, summarised past them.
func (f *frameworkLines) end(result string, rest []byte) {
	name, elapsed := nameAndElapsed(rest)
	if key := keyOf(name); f.open[key] > 0 {
		f.opened--
		if f.open[key]--; f.open[key] == 0 {
			delete(f.open, key)
		}
	}
	if f.counts == nil {
		f.counts = map[string]int{}
	}
	f.counts[result]++
	// The bound is checked before the cut, with the cut's longest length: a summarised end costs no
	// copy of its name.
	if f.summarised || f.resultBytes+resultSize+min(len(name), maximumNameBytes) > maximumResultBytes {
		f.summarised = true
		return
	}
	kept, truncated := name, len(name) > maximumNameBytes
	if truncated {
		kept = bytes.ToValidUTF8(name[:maximumNameBytes], nil)
	}
	f.resultBytes += resultSize + len(kept)
	f.tests = append(f.tests, TestResult{Name: string(kept), Truncated: truncated, Result: result, Elapsed: elapsed})
}

func (f *frameworkLines) passBound(reason string) {
	if f.cut == "" {
		f.cut = reason
	}
}

// nameAndElapsed splits "<name> (<seconds>s)".
func nameAndElapsed(rest []byte) ([]byte, time.Duration) {
	open := bytes.LastIndex(rest, []byte(" ("))
	if open < 0 || !bytes.HasSuffix(rest, []byte("s)")) {
		return rest, 0
	}
	seconds, err := strconv.ParseFloat(string(rest[open+2:len(rest)-2]), 64)
	if err != nil {
		return rest, 0
	}
	return rest[:open], time.Duration(seconds * float64(time.Second))
}
