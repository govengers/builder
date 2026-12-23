package units

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"time"
)

// The bounds of a build's compile logs in its results (B120): each log is cut to its first and
// last CompileLogPart bytes, and the logs together hold at most CompileLogsBytes; a log past that
// total travels as its notice alone.
const (
	CompileLogPart   = 8 << 10
	CompileLogsBytes = 1 << 20
)

// CompileLogDropped is the notice of a compile log the build's results had no room for (B120).
const CompileLogDropped = "the log exceeds the build's bound"

// compileLogCut joins a cut log's head and tail.
const compileLogCut = "\n[... the compiler output was cut here ...]\n"

// NotCachedNotice is the notice of a unit whose input log exceeds MaximumInputLogBytes (B123): its
// results carry it instead of the log.
var NotCachedNotice = ErrInputsOverBound.Error()

// BuildResults are a build's results in its unitResults frame (B120): the job's report.json as it
// wrote it (null when it wrote none or not JSON; the leader checks it with Check, which needs the
// module path the agent does not know), every test binary the agent copied out with the sha256
// and size the agent took of it itself, and the compile logs that are not empty, cut to their
// bounds.
type BuildResults struct {
	Report   json.RawMessage `json:"report"`
	Binaries []BuiltBinary   `json:"binaries"`
	Logs     []CompileLog    `json:"logs"`
}

// WorkersFlag names, before its number, how many compiles `builder units build` runs at once.
const WorkersFlag = "--workers="

// StepsName is the file of its outputs a build writes its steps' times to. It is a figure: it
// counts against no bound of the outputs, and nothing about it can change the build's end.
const StepsName = "steps.json"

// BuildSteps are the times of a build's own steps (B120): the listing and the compiles. Each is
// nil where it was not measured, never a zero for it. The job's word, for measuring only.
type BuildSteps struct {
	List    *time.Duration `json:"list,omitempty"`
	Compile *time.Duration `json:"compile,omitempty"`
}

// BuiltBinary is one test binary a build left: its index (BinaryName), sha256 and bytes.
type BuiltBinary struct {
	Index  int    `json:"index"`
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// CompileLog is one candidate's compiler output (LogName): its bytes as Cut answers them, any
// bytes (base64 in JSON), or none with Notice CompileLogDropped.
type CompileLog struct {
	Index  int    `json:"index"`
	Text   []byte `json:"text"`
	Notice string `json:"notice,omitempty"`
}

// CutCompileLog cuts a compile log to its first and last CompileLogPart bytes.
func CutCompileLog(log []byte) []byte {
	if len(log) <= 2*CompileLogPart {
		return log
	}
	cut := make([]byte, 0, 2*CompileLogPart+len(compileLogCut))
	cut = append(cut, log[:CompileLogPart]...)
	cut = append(cut, compileLogCut...)
	return append(cut, log[len(log)-CompileLogPart:]...)
}

// UnitRunResults are a unit's results in its unitResults frame (B123): the exit status the runner
// reaped, the evidence ReadEvidence took of its test2json stream, and its raw input log
// (`-test.testlogfile`, any bytes, base64 in JSON), or none with NotCachedNotice past
// MaximumInputLogBytes.
type UnitRunResults struct {
	ExitStatus int      `json:"exitStatus"`
	Evidence   Evidence `json:"evidence"`
	InputLog   []byte   `json:"inputLog"`
	Notice     string   `json:"notice,omitempty"`
}

// MaximumResultsBytes bounds a unitResults frame's results (B123), counted as the frame carries them:
// compact JSON with encoding/json's escapes (a `<` takes six bytes, a log's bytes base64).
const MaximumResultsBytes = 3 << 20

// ResultsBudget is what the Encode functions let results take of the frame's bound: 64 KiB below it,
// headroom for the frame's own envelope around them (type, assignment, fence), as ruled for B123.
const ResultsBudget = MaximumResultsBytes - 64<<10

// ErrResultsTooLarge is results that do not fit the frame even with their optional detail dropped.
var ErrResultsTooLarge = fmt.Errorf("units: results past the frame's bound of %d bytes", MaximumResultsBytes)

// FrameBytes is the length of encoded results as a unitResults frame carries them.
func FrameBytes(encoded []byte) int {
	framed, err := json.Marshal(json.RawMessage(encoded))
	if err != nil {
		return len(encoded)
	}
	return len(framed)
}

// EncodeUnitRunResults encodes a unit's results to fit the frame (B123): its exit status, evidence
// counts and input log are mandatory; past the bound its tests' detail is summarised, the failed
// tests kept first, the rest in their order, as many as fit, and Summarised set. What it answers the
// leader's DecodeUnitRunResults takes.
func EncodeUnitRunResults(results UnitRunResults) ([]byte, error) {
	encoded, err := json.Marshal(results)
	if err != nil {
		return nil, err
	}
	if FrameBytes(encoded) <= ResultsBudget {
		return validUnit(encoded)
	}
	tests := slices.Clone(results.Evidence.Tests)
	failedFirst := func(test TestResult) int {
		if test.Result == "FAIL" {
			return 0
		}
		return 1
	}
	slices.SortStableFunc(tests, func(first, second TestResult) int { return failedFirst(first) - failedFirst(second) })
	results.Evidence.Summarised = true
	fits := func(kept int) ([]byte, bool) {
		results.Evidence.Tests = tests[:kept]
		encoded, err := json.Marshal(results)
		return encoded, err == nil && FrameBytes(encoded) <= ResultsBudget
	}
	kept := sort.Search(len(tests)+1, func(count int) bool { _, ok := fits(count); return !ok }) - 1
	if kept < 0 {
		return nil, ErrResultsTooLarge
	}
	encoded, _ = fits(kept)
	return validUnit(encoded)
}

// validUnit answers encoded unit results only once the leader's rules take them: an error, never a
// frame the leader refuses at every resend.
func validUnit(encoded []byte) ([]byte, error) {
	if _, err := DecodeUnitRunResults(encoded); err != nil {
		return nil, err
	}
	return encoded, nil
}

// EncodeBuildResults encodes a build's results to fit the frame (B120): its report and binaries are
// mandatory; its compile logs' text totals at most CompileLogsBytes, and past the frame's bound the
// later logs travel as their notice alone too. What it answers the leader's DecodeBuildResults takes.
func EncodeBuildResults(results BuildResults) ([]byte, error) {
	results.Logs = withinLogsBytes(results.Logs)
	encoded, err := json.Marshal(results)
	if err != nil {
		return nil, err
	}
	if FrameBytes(encoded) <= ResultsBudget {
		return validBuild(encoded)
	}
	logs := slices.Clone(results.Logs)
	fits := func(kept int) ([]byte, bool) {
		results.Logs = slices.Clone(logs)
		for index := range results.Logs[kept:] {
			if len(results.Logs[kept+index].Text) > 0 {
				results.Logs[kept+index] = CompileLog{Index: results.Logs[kept+index].Index, Notice: CompileLogDropped}
			}
		}
		encoded, err := json.Marshal(results)
		return encoded, err == nil && FrameBytes(encoded) <= ResultsBudget
	}
	kept := sort.Search(len(logs)+1, func(count int) bool { _, ok := fits(count); return !ok }) - 1
	if kept < 0 {
		return nil, ErrResultsTooLarge
	}
	encoded, _ = fits(kept)
	return validBuild(encoded)
}

// withinLogsBytes keeps the logs' text while it totals at most CompileLogsBytes, in their order,
// and sends every later log as its notice alone (B120).
func withinLogsBytes(logs []CompileLog) []CompileLog {
	kept, total := make([]CompileLog, 0, len(logs)), 0
	for _, log := range logs {
		if len(log.Text) > 0 && total+len(log.Text) > CompileLogsBytes {
			log = CompileLog{Index: log.Index, Notice: CompileLogDropped}
		}
		total += len(log.Text)
		kept = append(kept, log)
	}
	return kept
}

// validBuild answers encoded build results only once the leader's rules take them.
func validBuild(encoded []byte) ([]byte, error) {
	if _, err := DecodeBuildResults(encoded); err != nil {
		return nil, err
	}
	return encoded, nil
}

// sha256Hex is a SHA-256 in lowercase hex.
var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ErrResults is results a unitResults frame cannot carry: not their kind's JSON, or past a bound.
var ErrResults = errors.New("units: malformed results")

// DecodeBuildResults decodes a build's results strictly and validates them.
func DecodeBuildResults(encoded []byte) (BuildResults, error) {
	var results BuildResults
	if err := decodeStrictly(encoded, &results); err != nil {
		return BuildResults{}, err
	}
	return results, results.Validate()
}

// DecodeUnitRunResults decodes a unit's results strictly and validates them. The exit status must
// be there and not null: its zero is a green unit.
func DecodeUnitRunResults(encoded []byte) (UnitRunResults, error) {
	var decoded struct {
		UnitRunResults
		ExitStatus *int `json:"exitStatus"`
	}
	if err := decodeStrictly(encoded, &decoded); err != nil {
		return UnitRunResults{}, err
	}
	if decoded.ExitStatus == nil {
		return UnitRunResults{}, fmt.Errorf("%w: no exit status", ErrResults)
	}
	results := decoded.UnitRunResults
	results.ExitStatus = *decoded.ExitStatus
	return results, results.Validate()
}

// decodeStrictly decodes one JSON object without unknown fields and without trailing data.
func decodeStrictly(encoded []byte, into any) error {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		return fmt.Errorf("%w: %w", ErrResults, err)
	}
	if decoder.More() {
		return fmt.Errorf("%w: data after the results", ErrResults)
	}
	return nil
}

// Validate checks a build's results: each binary and log named once by an index of 0 or more, each
// binary with a sha256 and its bytes, each log within its cut or dropped with its notice, the logs
// within CompileLogsBytes. The report is the job's own word and not checked here (Check).
func (r BuildResults) Validate() error {
	binaries := make(map[int]bool, len(r.Binaries))
	for _, binary := range r.Binaries {
		if binary.Index < 0 || binaries[binary.Index] || !sha256Hex.MatchString(binary.SHA256) || binary.Bytes <= 0 {
			return fmt.Errorf("%w: the binary %d is named once, with its sha256 in lowercase hex and its bytes", ErrResults, binary.Index)
		}
		binaries[binary.Index] = true
	}
	logs, total := make(map[int]bool, len(r.Logs)), 0
	for _, log := range r.Logs {
		dropped := log.Notice == CompileLogDropped && len(log.Text) == 0
		kept := log.Notice == "" && len(log.Text) > 0 && len(log.Text) <= 2*CompileLogPart+len(compileLogCut)
		if log.Index < 0 || logs[log.Index] || (!dropped && !kept) {
			return fmt.Errorf("%w: the log %d is named once, with its text within its cut or dropped with its notice", ErrResults, log.Index)
		}
		logs[log.Index] = true
		total += len(log.Text)
	}
	if total > CompileLogsBytes {
		return fmt.Errorf("%w: the logs exceed %d bytes", ErrResults, CompileLogsBytes)
	}
	return nil
}

// Validate checks a unit's results: the evidence's outcome is the exit status's, its counts and
// tests are what ReadEvidence can answer, and the input log is within its bound or absent with its
// notice.
func (r UnitRunResults) Validate() error {
	outcome := OutcomeRed
	if r.ExitStatus == 0 {
		outcome = OutcomeGreen
	}
	evidence := r.Evidence
	switch {
	case r.ExitStatus < 0:
		return fmt.Errorf("%w: an exit status below 0", ErrResults)
	case evidence.Outcome != outcome:
		return fmt.Errorf("%w: the evidence's outcome %q is not the exit status %d's", ErrResults, evidence.Outcome, r.ExitStatus)
	case evidence.Passed < 0 || evidence.Failed < 0 || evidence.Skipped < 0:
		return fmt.Errorf("%w: a test count below 0", ErrResults)
	case len(r.InputLog) > MaximumInputLogBytes:
		return fmt.Errorf("%w: an input log past %d bytes", ErrResults, MaximumInputLogBytes)
	case r.InputLog == nil && r.Notice != NotCachedNotice, r.InputLog != nil && r.Notice != "":
		return fmt.Errorf("%w: an input log, or none with the notice %q", ErrResults, NotCachedNotice)
	}
	for _, test := range evidence.Tests {
		if len(test.Name) > maximumNameBytes || (test.Result != "PASS" && test.Result != "FAIL" && test.Result != "SKIP") || test.Elapsed < 0 {
			return fmt.Errorf("%w: the test %q is a name of at most %d bytes, PASS, FAIL or SKIP and an elapsed time", ErrResults, test.Name, maximumNameBytes)
		}
	}
	return nil
}
