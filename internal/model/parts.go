package model

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The bounds of a recipe's parts (B135); the database bounds their stored size.
const (
	maximumParts  = 32
	maximumShards = 32
	// MaximumPartRuns bounds the runs one recipe's parts make, every shard counted.
	MaximumPartRuns = 64
	// maximumPartsBytes bounds a declaration's canonical JSON, as the columns' CHECKs do.
	maximumPartsBytes = 64 << 10
)

// SummaryKilledForMemory is the summary of a run whose sandbox the kernel killed for memory (B88),
// whoever executed it. The index runs_part_failed and its query write it out.
const SummaryKilledForMemory = "killed for memory"

// Part is one named part of a recipe (B135): an ordinary run of its own with this command and
// timeout, or Shards runs of it that learn which one they are from their environment. Image is the
// sandbox image of its runs, empty for the project's. With a Target the server chooses how many
// shards a split run makes, at most Shards, from the part's recorded times.
type Part struct {
	Name    string
	Command []string
	Shards  int
	Timeout time.Duration
	Image   string
	// Outputs are the files the part's command leaves for the closing part (B140): path.Match
	// patterns relative to its workspace.
	Outputs []string
	// Closing is the part that runs after every other one ended green and reads their outputs
	// (B140): declared last.
	Closing bool
	// Inputs, when set, are all of the tree the part's run holds (B141).
	Inputs []string
	// Needs names the parts declared before this one whose outputs it is given (B168): it follows
	// them.
	Needs []string
	// Target, when set, is how long the longest shard should take: the server then chooses the
	// count of shards, at most Shards, from the part's recorded times (B135).
	Target time.Duration
}

// canonicalPart is a part's one encoding. Further fields go at the end, omitted when unset, so a
// stored declaration keeps its bytes.
type canonicalPart struct {
	Name           string   `json:"name"`
	Command        []string `json:"command"`
	Shards         int      `json:"shards"`
	TimeoutSeconds int64    `json:"timeoutSeconds"`
	Image          string   `json:"image,omitempty"`
	Outputs        []string `json:"outputs,omitempty"`
	Closing        bool     `json:"closing,omitempty"`
	Inputs         []string `json:"inputs,omitempty"`
	TargetSeconds  int64    `json:"targetSeconds,omitempty"`
	Needs          []string `json:"needs,omitempty"`
}

// CanonicalParts is the declaration's canonical JSON, in the declared order: it is the order the
// parts are queued in (B136).
func CanonicalParts(parts []Part) string {
	stored := make([]canonicalPart, 0, len(parts))
	for _, part := range parts {
		stored = append(stored, canonicalPart{Name: part.Name, Command: part.Command, Shards: part.Shards, TimeoutSeconds: int64(part.Timeout / time.Second), Image: part.Image, Outputs: part.Outputs, Closing: part.Closing, Inputs: part.Inputs, TargetSeconds: int64(part.Target / time.Second), Needs: part.Needs})
	}
	encoded, err := json.Marshal(stored)
	if err != nil {
		panic("model: a parts declaration is always encodable: " + err.Error())
	}
	return string(encoded)
}

// ParseParts reads a declaration from its canonical JSON (a stored copy). A field this server
// does not know is refused, and so is every part that breaks a rule of B135, a missing number of
// shards or timeout among them: a declaration it would execute only half of is none.
func ParseParts(encoded []byte) ([]Part, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var stored []canonicalPart
	if err := decoder.Decode(&stored); err != nil {
		return nil, fmt.Errorf("parse a parts declaration: %w", err)
	}
	parts := make([]Part, 0, len(stored))
	for _, part := range stored {
		parts = append(parts, Part{Name: part.Name, Command: part.Command, Shards: part.Shards, Timeout: time.Duration(part.TimeoutSeconds) * time.Second, Image: part.Image, Outputs: part.Outputs, Closing: part.Closing, Inputs: part.Inputs, Target: time.Duration(part.TargetSeconds) * time.Second, Needs: part.Needs})
	}
	broken := violations{}
	validateParts(broken, "parts", parts)
	if err := broken.err(); err != nil {
		return nil, fmt.Errorf("parse a parts declaration: %w", err)
	}
	return parts, nil
}

// withPartDefaults answers recipes with every part's unset shards (1) and timeout (the recipe's)
// filled in; the caller's recipes stay as they are.
func withPartDefaults(recipe Recipe) Recipe {
	if recipe.Parts == nil {
		return recipe
	}
	filled := make([]Part, len(recipe.Parts))
	for index, part := range recipe.Parts {
		if part.Shards == 0 {
			part.Shards = 1
		}
		if part.Timeout == 0 {
			part.Timeout = recipe.Timeout
		}
		filled[index] = part
	}
	recipe.Parts = filled
	return recipe
}

// validateParts names the broken rules of a recipe's parts under field (B135).
func validateParts(broken violations, field string, parts []Part) {
	if len(parts) == 0 || len(parts) > maximumParts {
		broken.add(field, "1 to 32 parts")
		return
	}
	seen := make(map[string]bool, len(parts))
	runs := 0
	for index, part := range parts {
		entry := field + "[" + strconv.Itoa(index) + "]"
		if !recipeNamePattern.MatchString(part.Name) || seen[part.Name] {
			broken.add(entry+".name", "unique, lower-case letters, digits and '-', at most 63")
		}
		seen[part.Name] = true
		validatePart(broken, entry, part)
		validateOutputs(broken, entry, parts, index)
		validatePartInputs(broken, entry, part.Inputs)
		validateNeeds(broken, entry, parts, index)
		runs += max(part.Shards, 1)
	}
	if runs > MaximumPartRuns {
		broken.add(field, "at most 64 runs, every shard counted")
	}
	if len(CanonicalParts(parts)) > maximumPartsBytes {
		broken.add(field, "at most 64 KiB")
	}
}

// validatePartInputs names the broken rule of a part's inputs, unset ones keeping every rule (B141).
func validatePartInputs(broken violations, entry string, inputs []string) {
	if inputs != nil && (len(inputs) == 0 || len(inputs) > maximumUnitInputs || !validInputGlobs(inputs)) {
		broken.add(entry+".inputs", inputsRule(inputs,
			"1 to 50 unique paths of the tree, each a path.Match pattern relative to /workspace, without '..' or a leading '/', optionally ending in \"/...\" for the subtree"))
	}
}

// validatePart names the broken rules of one part under entry, its name's aside.
func validatePart(broken violations, entry string, part Part) {
	if !validCommand(part.Command) {
		broken.add(entry+".command", "1 to 100 arguments of valid UTF-8 without NUL, the first not empty, each at most 4096 bytes")
	}
	if part.Shards < 1 || part.Shards > maximumShards {
		broken.add(entry+".shards", "1 to 32")
	}
	if part.Image != "" && !validImage(part.Image) {
		broken.add(entry+".image", imageRule)
	}
	if part.Timeout < time.Second || part.Timeout > maximumRecipeTimeout || part.Timeout%time.Second != 0 {
		broken.add(entry+".timeoutSeconds", "1 to 86400")
	}
	if part.Target != 0 && !validTarget(part) {
		broken.add(entry+".targetSeconds", "1 to 86400, for a part with 2 shards or more")
	}
}

// validTarget says whether the part may have its target: whole seconds up to a recipe's longest
// timeout, on a part whose shards leave a choice.
func validTarget(part Part) bool {
	return part.Shards >= 2 && part.Target >= time.Second && part.Target <= maximumRecipeTimeout && part.Target%time.Second == 0
}

// Shard says which of a part's shards a run is (B135), from 1. The zero value is a run that is no
// shard.
type Shard struct {
	Index int `json:"index"`
	Total int `json:"total"`
}

// The variables a shard's command reads (B135).
const (
	shardIndexVariable = "BUILDER_SHARD_INDEX"
	shardTotalVariable = "BUILDER_SHARD_TOTAL"
)

// Policy is the execution policy a shard's run is recorded and looked up under (B74, B137): the
// executor's policy and which shard it is, hashed. A server that knows no shards can then neither
// answer a whole run from a shard's verdict nor write a row a shard is answered from. A run that
// is no shard keeps the executor's policy as it is.
func (s Shard) Policy(policy string) string {
	if s.Total == 0 || policy == "" {
		return policy
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(fmt.Appendf(nil, "%s shard %d/%d", policy, s.Index, s.Total)))
}

// Variables are what a shard adds to its command's environment, none for a run that is no shard.
func (s Shard) Variables() []string {
	if s.Total == 0 {
		return nil
	}
	return []string{shardIndexVariable + "=" + strconv.Itoa(s.Index), shardTotalVariable + "=" + strconv.Itoa(s.Total)}
}

// PartLabel names a part run for a person: "lint", or "unit 2/4" for a shard.
func (r Run) PartLabel() string {
	if r.Shard.Total <= 1 {
		return r.Part
	}
	return fmt.Sprintf("%s %d/%d", r.Part, r.Shard.Index, r.Shard.Total)
}

// Split says whether the run's recipe is split into parts (B136): it never takes a slot, its
// parts execute.
func (r Run) Split() bool { return r.Recipe.Parts != nil }

// IsPart says whether the run is a part of a split run.
func (r Run) IsPart() bool { return r.ParentRun != nil }

// Unmerged says whether the run is a part that ended and whose end its parent has not taken yet.
func (r Run) Unmerged() bool { return r.IsPart() && r.State.Ended() && r.PartMergedAt == nil }

// Begun answers the queued split run running (B136): no sandbox takes it.
func (r Run) Begun() (Run, error) {
	if !r.Split() {
		return Run{}, fmt.Errorf("run %s is not split into parts: %w", r.ID, ErrInvalid)
	}
	if r.State != RunStateQueued {
		return Run{}, fmt.Errorf("run %s is %s, only a queued run begins: %w", r.ID, r.State, ErrConflict)
	}
	return r.moved(RunStateRunning)
}

// PartRuns are the runs the queued split run begins with: those of its parts that follow none
// (B168), the closing part's aside, in declared order, without ids (B136):
// each copies the parent's project, kind, freshness, requester and tree, its image where the part
// names none, and names commit, the one its workspace sits at, as a run with that ref would (B69), so it is executed, keyed and
// answered as such a run. A declaration with a part that would make no run makes none at all, so
// the runs are never fewer than the declaration's shards together.
func (r Run) PartRuns(commit string) []Run {
	runs := make([]Run, 0, len(r.Recipe.Parts))
	for _, part := range r.Recipe.Parts {
		if part.Closing || len(part.Needs) > 0 {
			continue
		}
		if part.Shards < 1 {
			return nil
		}
		runs = append(runs, r.shardRuns(part, commit)...)
	}
	return runs
}

// shardRuns are the runs of one part, without ids: one for each of its shards.
func (r Run) shardRuns(part Part, commit string) []Run {
	runs := make([]Run, 0, max(part.Shards, 0))
	for index := 1; index <= part.Shards; index++ {
		child := r.partRun(part, commit)
		if part.Shards > 1 || part.Target != 0 { // with a target also 1 of 1 (B135)
			child.Shard = Shard{Index: index, Total: part.Shards}
		}
		runs = append(runs, child)
	}
	return runs
}

func (r Run) partRun(part Part, commit string) Run {
	return Run{
		ProjectID: r.ProjectID, Project: r.Project,
		Recipe: Recipe{Name: r.Recipe.Name, Command: part.Command, Timeout: part.Timeout, Kind: r.Recipe.Kind},
		Image:  cmp.Or(part.Image, r.Image), Files: PartFiles{Outputs: part.Outputs, Prepares: r.prepares(part.Name), Needs: part.Needs}, State: RunStateQueued, Commit: commit, Tree: r.Tree, TreeTotals: r.TreeTotals,
		RequestedBy: r.RequestedBy, Fresh: r.Fresh, First: r.First, Last: r.Last, ParentRun: &r.ID, Part: part.Name,
	}
}

// WithShards answers the split run with counts as the shard counts of the parts of those names,
// each between 1 and the declared one; any other count leaves the declared one.
func (r Run) WithShards(counts map[string]int) Run {
	r.Recipe.Parts = slices.Clone(r.Recipe.Parts)
	for index, part := range r.Recipe.Parts {
		if count := counts[part.Name]; count >= 1 && count <= part.Shards {
			r.Recipe.Parts[index].Shards = count
		}
	}
	return r
}

// Holds says whether parts are ones the split run's declaration makes, by name and shard and
// never by the order of their ids, which a follower inserted by a later leader, its clock behind,
// does not keep: one run for every part that follows none and each of its shards, with its command
// and timeout, and at least one (B136); of a follower none or all of its shards, only with the
// green and merged runs of the parts it needs and each given files of every one of them (B168);
// and, once every follower is there and every other run is green and merged, at most one of the
// closing part (B140). A part with a target has as many shards as its runs say, at most the
// declared ones. A declaration this server cannot read makes none.
func (r Run) Holds(parts []Run) bool {
	runs := map[string][]Run{}
	for _, run := range parts {
		runs[run.Part] = append(runs[run.Part], run)
	}
	chosen := map[string]int{}
	for name, got := range runs {
		chosen[name] = max(got[0].Shard.Total, 1)
	}
	for _, part := range r.Recipe.Parts {
		if part.Target == 0 {
			delete(chosen, part.Name)
		}
	}
	split := r.WithShards(chosen)
	began, unfollowed, closing := 0, false, []Run(nil)
	for _, part := range split.Recipe.Parts {
		got, there := runs[part.Name]
		delete(runs, part.Name)
		switch {
		case part.Closing:
			closing = got
		case len(part.Needs) == 0:
			if !split.madeOf(part, got) {
				return false
			}
			began++
		case !there:
			unfollowed = true
		case !split.madeOf(part, got) || !allGreen(part.Needs, parts) ||
			slices.ContainsFunc(got, func(run Run) bool { _, missing := unfed(part.Needs, run.Files.Inputs); return missing }):
			return false
		}
	}
	if began == 0 || len(runs) > 0 {
		return false
	}
	if closing == nil {
		return true
	}
	declared, _ := r.ClosingPart()
	return !unfollowed && declaredAs([]Run{r.partRun(declared, "")}, closing) &&
		!slices.ContainsFunc(parts, func(run Run) bool { return run.Part != declared.Name && !mergedGreen(run) })
}

// madeOf says whether got are the runs of the part, one for each of its shards, in any order.
func (r Run) madeOf(part Part, got []Run) bool {
	ordered := slices.Clone(got)
	slices.SortFunc(ordered, func(left, right Run) int { return cmp.Compare(left.Shard.Index, right.Shard.Index) })
	return len(got) > 0 && declaredAs(r.shardRuns(part, ""), ordered)
}

// declaredAs says whether the runs are the declared ones, one for one.
func declaredAs(declared, runs []Run) bool {
	return slices.EqualFunc(declared, runs, func(want, got Run) bool {
		return want.Part == got.Part && want.Shard == got.Shard && want.Image == got.Image &&
			slices.Equal(want.Recipe.Command, got.Recipe.Command) && want.Recipe.Timeout == got.Recipe.Timeout
	})
}

// ofPart finds the runs of the part of that name.
func ofPart(name string) func(Run) bool {
	return func(run Run) bool { return run.Part == name }
}

// SummaryUnreadableParts ends a split run whose declaration makes no runs, or others than it has:
// a later server's, with a field this one does not know (B135).
const SummaryUnreadableParts = "the recipe's parts cannot be read by this server"

// SummaryMovesFiles ends a split run that moves files between its parts on a server that
// executes the runs itself (B140).
const SummaryMovesFiles = "the run moves files between parts, which needs EXECUTION=agent"

// SummaryParentEnded is the summary of a part whose split run ended without it (B138).
func SummaryParentEnded(parent Run) string {
	if parent.State == RunStateCancelled {
		return "run " + parent.ID.String() + " was cancelled"
	}
	return "run " + parent.ID.String() + " ended without its parts"
}

// mergedGreen says whether the part's run ended green and is in its split run's log.
func mergedGreen(run Run) bool {
	return run.State.Ended() && run.Verdict == VerdictGreen && run.PartMergedAt != nil
}

// lacking is how many parts of the declaration, the closing one included, do not have exactly
// their runs among parts: each shard once, all of one total.
func (r Run) lacking(parts []Run) int {
	lacking := 0
	for _, part := range r.Recipe.Parts {
		var got []Shard
		for _, run := range parts {
			if run.Part == part.Name {
				got = append(got, run.Shard)
			}
		}
		if part.Target != 0 && len(got) > 0 {
			part.Shards = max(got[0].Total, 1)
		}
		slices.SortFunc(got, func(left, right Shard) int { return cmp.Compare(left.Index, right.Index) })
		var want []Shard
		for _, run := range r.shardRuns(part, "") {
			want = append(want, run.Shard)
		}
		if len(got) == 0 || !slices.Equal(got, want) {
			lacking++
		}
	}
	return lacking
}

// MergeParts is the outcome of the split run whose declared parts' runs all ended (B138):
// errored unless parts are exactly that many, above none, and all ended; else red if any part is red,
// else errored if any is errored or was cancelled, else green. parts are in the order they were
// merged: the exit code is that of the first red one whose command has one, a command that failed
// by itself before one that timed out. A split run timed out (B132) only when every red part did.
// It is never green while a part of parent's declaration, a follower or the closing part too,
// lacks a run (B168).
func MergeParts(parent Run, declared int, parts []Run) Outcome {
	ended := 0
	for _, part := range parts {
		if part.State.Ended() {
			ended++
		}
	}
	if declared <= 0 || ended != declared || len(parts) != declared {
		return Errored(fmt.Sprintf("%d of %d declared parts ended", ended, max(declared, 0)))
	}
	var red, errored []Run
	recorded := 0
	for _, part := range parts {
		switch {
		case part.Verdict == VerdictRed:
			red = append(red, part)
		case part.Verdict != VerdictGreen:
			errored = append(errored, part)
		case part.AnsweredFrom != nil:
			recorded++
		}
	}
	lacking := parent.lacking(parts)
	switch {
	case len(red) > 0:
		return Outcome{
			Verdict: VerdictRed, TimedOut: !slices.ContainsFunc(red, func(part Run) bool { return !part.TimedOut }), ExitCode: partsExitCode(red),
			Summary: parent.failedSummary("red", red, parts),
		}
	case len(errored) > 0:
		return Outcome{Verdict: VerdictErrored, Summary: parent.failedSummary("errored", errored, parts)}
	case lacking > 0:
		return Errored(fmt.Sprintf("%d declared parts did not run", lacking))
	}
	summary := fmt.Sprintf("%d parts green", len(parts))
	if recorded > 0 {
		summary += fmt.Sprintf(", %d from the record", recorded)
	}
	return Outcome{Verdict: VerdictGreen, ExitCode: new(0), Summary: summary}
}

// partsExitCode is the exit code of the first of the red parts whose command has one, one that
// did not time out before one that did; nil when none has: a part may end without its command.
func partsExitCode(red []Run) *int {
	ran := func(part Run) bool { return part.ExitCode != nil }
	first := slices.IndexFunc(red, func(part Run) bool { return ran(part) && !part.TimedOut })
	if first < 0 {
		first = slices.IndexFunc(red, ran)
	}
	if first < 0 {
		return nil
	}
	return red[first].ExitCode
}

// failedSummary is the summary of a split run that is not green: what kept the rest from running
// first, each needed part that did once (B168) and then the closing part (B140), and the failed
// parts behind it, which the bound cuts. Where the bound does not hold all that kept followers from
// running, some are counted only, so the closing part's reason stays.
func (r Run) failedSummary(verb string, failed, parts []Run) string {
	var reasons []string
	nevers := r.Followers(parts).Never
	for _, needed := range r.Recipe.Parts {
		if reason, kept := keptBy(nevers, needed.Name); kept {
			reasons = append(reasons, reason)
		}
	}
	unrun := ""
	if closing, declared := r.ClosingPart(); declared && !slices.ContainsFunc(parts, ofPart(closing.Name)) {
		unrun = ClosingNotRun(parts)
	}
	if unrun == "" {
		reasons = counted(reasons, maximumSummaryLength)
	} else {
		reasons = append(counted(reasons, maximumSummaryLength-len("; ")-len(unrun)), unrun)
	}
	return SummaryLine(strings.Join(append(reasons, partsSummary(verb, failed, len(parts))), "; "))
}

// keptBy is what the part of that name kept from running, said of the first follower it did.
func keptBy(nevers []NotRun, name string) (string, bool) {
	for _, never := range nevers {
		for _, blocker := range never.Blockers {
			if blocker.Part == name {
				return never.reason(blocker), true
			}
		}
	}
	return "", false
}

// counted is reasons as they fit into room bytes joined: as many as do, then how many more there are.
func counted(reasons []string, room int) []string {
	listed := reasons
	for kept := len(reasons) - 1; kept >= 0 && len(strings.Join(listed, "; ")) > room; kept-- {
		listed = append(slices.Clone(reasons[:kept]), fmt.Sprintf("and %d more", len(reasons)-kept))
	}
	return listed
}

// partsSummary names the parts that failed, in the order of their declaration (their ids').
func partsSummary(verb string, failed []Run, total int) string {
	ordered := sortedByID(failed)
	labels := make([]string, 0, len(ordered))
	for _, part := range ordered {
		label := part.PartLabel()
		if part.TimedOut {
			label += " (timed out)"
		}
		labels = append(labels, label)
	}
	return SummaryLine(fmt.Sprintf("%d of %d parts %s: %s", len(failed), total, verb, strings.Join(labels, ", ")))
}

func sortedByID(runs []Run) []Run {
	ordered := slices.Clone(runs)
	slices.SortFunc(ordered, func(left, right Run) int { return bytes.Compare(left.ID[:], right.ID[:]) })
	return ordered
}
