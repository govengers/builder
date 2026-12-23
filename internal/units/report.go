package units

// What the leader and a run's build exchange about Go units (design B120): the plan the leader
// hands the build, the report the build writes, and the leader's check of that report, which is the
// job's own word and never trusted beyond its own run.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"unicode/utf8"
)

// Plan is the build's `inputs/plan.json` (B120): the recipe's package patterns, its build tags,
// whether its flags hold -race, and the leader's candidates, every directory of the tree a pattern
// selects (relative to /workspace, "." for the root), in the order the report's binaries are
// numbered by.
type Plan struct {
	Patterns   []string `json:"patterns"`
	Tags       []string `json:"tags"`
	Race       bool     `json:"race"`
	Candidates []string `json:"candidates"`
}

// The states of a candidate in a report.
const (
	StateCompiled = "compiled" // its package compiled: with tests, a test binary; without, nothing written
	StateFailed   = "failed"   // its package did not list or compile; its log says why
	StateExcluded = "excluded" // no file of the directory matches the build constraints
)

// ReportEntry is one candidate in the build's `outputs/report.json`: its directory, its import path,
// its state, whether it has tests under the build's constraints, and the index of its test binary
// (`<index>.test` in the outputs) or nil.
type ReportEntry struct {
	Directory  string `json:"directory"`
	ImportPath string `json:"importPath"`
	State      string `json:"state"`
	Tests      bool   `json:"tests"`
	Binary     *int   `json:"binary"`
}

// NoReport is the notice of a candidate without exactly one valid entry (B120): absence never
// means compiled.
const NoReport = "the build did not report"

// Checked is one candidate after the leader's check: its valid entry, or Notice NoReport.
type Checked struct {
	Candidate string
	Entry     *ReportEntry
	Notice    string
}

// Check is the leader's check of a build's report against its plan (B120): exactly one valid entry
// per candidate. An entry is invalid when its directory is no candidate, its import path lies
// outside the main module (modulePath) or does not match its directory, its state is unknown, its
// binary is not one of binaries (the indexes of the test binaries the agent found and hashed),
// a binary belongs to a candidate other than its own, or it is `compiled` with tests and no binary,
// or carries a binary without being `compiled` with tests. A report that is missing or malformed
// leaves every candidate NoReport. The answer follows the plan's order.
func Check(plan Plan, modulePath string, report []byte, binaries map[int]bool) []Checked {
	checked := make([]Checked, len(plan.Candidates))
	index := make(map[string]int, len(plan.Candidates))
	for position, candidate := range plan.Candidates {
		checked[position] = Checked{Candidate: candidate, Notice: NoReport}
		index[candidate] = position
	}
	var entries []json.RawMessage
	if json.Unmarshal(report, &entries) != nil {
		return checked
	}
	seen := make(map[string]int, len(entries))
	valid := make(map[string]*ReportEntry, len(entries))
	for _, raw := range entries {
		var named struct{ Directory string }
		if json.Unmarshal(raw, &named) == nil {
			seen[named.Directory]++ // a malformed entry still repeats the directory it names
		}
		entry, ok := decodeEntry(raw)
		if !ok {
			continue // malformed: its candidate, if any, stays unreported
		}
		position, isCandidate := index[entry.Directory]
		if isCandidate && validEntry(entry, position, modulePath, binaries) {
			valid[entry.Directory] = entry
		}
	}
	for position, candidate := range plan.Candidates {
		if seen[candidate] == 1 && valid[candidate] != nil {
			checked[position].Entry, checked[position].Notice = valid[candidate], ""
		}
	}
	return checked
}

// decodeEntry decodes one entry strictly: every field, no other, and only binary may be null.
func decodeEntry(raw json.RawMessage) (*ReportEntry, bool) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return nil, false
	}
	for _, name := range []string{"directory", "importPath", "state", "tests", "binary"} {
		value, present := fields[name]
		if !present || (name != "binary" && string(value) == "null") {
			return nil, false
		}
	}
	var entry ReportEntry
	if decoder.Decode(&entry) != nil {
		return nil, false
	}
	return &entry, true
}

func validEntry(entry *ReportEntry, position int, modulePath string, binaries map[int]bool) bool {
	if entry.ImportPath != importPathOf(modulePath, entry.Directory) {
		return false // outside the main module, or not its directory's package
	}
	switch entry.State {
	case StateCompiled:
		if entry.Tests {
			return entry.Binary != nil && *entry.Binary == position && binaries[position]
		}
		return entry.Binary == nil
	case StateFailed, StateExcluded:
		return entry.Binary == nil && (entry.State != StateExcluded || !entry.Tests)
	}
	return false
}

// importPathOf is the import path of a directory of the main module.
func importPathOf(modulePath, directory string) string {
	if directory == "." {
		return modulePath
	}
	return path.Join(modulePath, directory)
}

// BinaryName is the file of a candidate's test binary in the build's outputs.
func BinaryName(index int) string { return fmt.Sprintf("%d.test", index) }

// LogName is the file of a candidate's compiler output in the build's outputs.
func LogName(index int) string { return fmt.Sprintf("%d.log", index) }

// ReportName is the build's report in its outputs.
const ReportName = "report.json"

// Validate checks the plan a build reads: at least one pattern and candidate, every candidate a
// clean directory relative to the workspace and named once.
func (p Plan) Validate() error {
	if len(p.Patterns) == 0 || len(p.Candidates) == 0 {
		return fmt.Errorf("the plan needs patterns and candidates")
	}
	if len(p.Candidates) > MaximumCandidates {
		return fmt.Errorf("%w: %d candidates, at most %d", ErrPlanTooLarge, len(p.Candidates), MaximumCandidates)
	}
	named := make(map[string]bool, len(p.Candidates))
	for _, candidate := range p.Candidates {
		if !ValidDirectory(candidate) || named[candidate] {
			return fmt.Errorf("the plan's candidate %q is not a clean directory named once", candidate)
		}
		if len(candidate) > MaximumCandidateBytes || !plainJSON(candidate) {
			return fmt.Errorf("%w: the candidate %q is over %d bytes or holds a character JSON escapes", ErrPlanTooLarge, candidate, MaximumCandidateBytes)
		}
		named[candidate] = true
	}
	return nil
}

// The bounds of a build's plan (B120), so its results fit their frame whatever it reports: at most
// MaximumCandidates candidates, each a directory of at most MaximumCandidateBytes that JSON writes as
// itself. Each candidate then costs its results at most about 1 KB (its report entry with a module
// path of up to 256 bytes, its binary, a dropped log's notice), 2 500 of them about 2.6 MB within the
// frame's 3 MiB, the compile logs fitted into what is left (EncodeBuildResults); at 3 000 the worst
// case no longer fits.
const (
	MaximumCandidates     = 2500
	MaximumCandidateBytes = 256
)

// ValidCandidate says whether a plan can name the directory: clean, within its bound and one
// JSON writes as itself. A package that is none is decided without a build (B120).
func ValidCandidate(candidate string) bool {
	return ValidDirectory(candidate) && len(candidate) <= MaximumCandidateBytes && plainJSON(candidate)
}

// ErrPlanTooLarge is a plan past its bounds: its build ends errored with the bound named.
var ErrPlanTooLarge = errors.New("the plan exceeds the build's bounds")

// plainJSON says whether JSON writes text as itself: valid UTF-8 without a control character, a
// quote, a backslash, an HTML character (<, >, &) or U+2028 and U+2029, which encoding/json escapes.
func plainJSON(text string) bool {
	if !utf8.ValidString(text) {
		return false
	}
	for _, character := range text {
		if character < 0x20 || strings.ContainsRune("\"\\<>&\u2028\u2029", character) {
			return false
		}
	}
	return true
}

// ValidDirectory says whether a package's directory is a clean directory relative to the
// workspace: "." or a clean relative path that does not leave it.
func ValidDirectory(directory string) bool {
	return directory == "." || (directory != "" && !strings.HasPrefix(directory, "/") && path.Clean(directory) == directory &&
		directory != ".." && !strings.HasPrefix(directory, "../"))
}

// The build's paths in its sandbox (B90, B123): the checkout, the leader's inputs, read-only,
// and the outputs the agent reads after the job exited.
const (
	WorkspaceDirectory = "/workspace"
	InputsDirectory    = "/opt/builder/inputs"
	OutputsDirectory   = "/opt/builder/outputs"
	PlanName           = "plan.json"
)
