package model

import (
	"slices"
	"strings"
)

// maximumNeeds bounds the parts one part needs (B168).
const maximumNeeds = 4

// Followers are the followers of a split run's declaration that have no run yet (B168), in
// declared order. While any is left the split run is not green.
type Followers struct {
	// Due are those whose needed parts all ended green and are merged: their runs are to be
	// inserted.
	Due []Part
	// Held are those a needed part of which has not ended or is not merged.
	Held []Part
	// Never are those a needed part of which ended other than green: they are never inserted.
	Never []NotRun
}

// Insertion is the runs of one follower, a shard each, and the runs the split run gives the parts
// it needs, each at its commit and tree: what their files must come from.
type Insertion struct {
	Runs  []Run
	Needs []Run
}

// NotRun is a follower that never runs, and the run of the needed part that keeps it from it.
type NotRun struct {
	Part    Part
	Blocker Run
}

// Unrun is how many followers have no run.
func (f Followers) Unrun() int { return len(f.Due) + len(f.Held) + len(f.Never) }

// Coming is how many runs the followers that may still be inserted have.
func (f Followers) Coming() int {
	runs := 0
	for _, part := range slices.Concat(f.Due, f.Held) {
		runs += part.Shards
	}
	return runs
}

// Lines are the split run's log lines of the followers that never run.
func (f Followers) Lines() string {
	var lines strings.Builder
	for _, never := range f.Never {
		verdict := string(never.Blocker.Verdict)
		if never.Blocker.State == RunStateCancelled {
			verdict = string(RunStateCancelled)
		}
		if never.Blocker.TimedOut {
			verdict += " (timed out)"
		}
		lines.WriteString("[builder] " + never.Part.Name + " not run: " + never.Blocker.Part + " is " + verdict + "\n")
	}
	return lines.String()
}

// Followers says what the record, parts being the split run's runs, leaves to do for the
// followers that have none of them.
func (r Run) Followers(parts []Run) Followers {
	followers := Followers{}
	for _, part := range r.Recipe.Parts {
		if len(part.Needs) == 0 || slices.ContainsFunc(parts, ofPart(part.Name)) {
			continue
		}
		if blocker, blocked := blockerOf(part.Needs, parts); blocked {
			followers.Never = append(followers.Never, NotRun{Part: part, Blocker: blocker})
			continue
		}
		merged := !slices.ContainsFunc(parts, func(run Run) bool { return slices.Contains(part.Needs, run.Part) && run.PartMergedAt == nil })
		if merged && allGreen(part.Needs, parts) {
			followers.Due = append(followers.Due, part)
		} else {
			followers.Held = append(followers.Held, part)
		}
	}
	return followers
}

// FollowerRuns are the runs of one follower of the split run, without ids, at commit.
func (r Run) FollowerRuns(part Part, commit string) []Run { return r.shardRuns(part, commit) }

// blockerOf is the first of the needed parts, as declared, whose run ended merged and not green.
func blockerOf(needs []string, parts []Run) (Run, bool) {
	for _, name := range needs {
		index := slices.IndexFunc(parts, ofPart(name))
		if index >= 0 && parts[index].State.Ended() && parts[index].PartMergedAt != nil && parts[index].Verdict != VerdictGreen {
			return parts[index], true
		}
	}
	return Run{}, false
}

// allGreen says whether each of the needed parts has its run, ended green.
func allGreen(needs []string, parts []Run) bool {
	return !slices.ContainsFunc(needs, func(name string) bool {
		index := slices.IndexFunc(parts, ofPart(name))
		return index < 0 || !parts[index].State.Ended() || parts[index].Verdict != VerdictGreen
	})
}

// prepares says whether some part of the recipe needs the part of that name.
func (r Run) prepares(name string) bool {
	return slices.ContainsFunc(r.Recipe.Parts, func(part Part) bool { return slices.Contains(part.Needs, name) })
}

// validateNeeds names the broken rule of the needs of parts[index], under entry (B168): one
// level, and only of parts that leave a file.
func validateNeeds(broken violations, entry string, parts []Part, index int) {
	needs := parts[index].Needs
	if needs == nil {
		return
	}
	preparing := func(name string) bool {
		at := slices.IndexFunc(parts[:index], func(part Part) bool { return part.Name == name })
		return at >= 0 && len(parts[at].Outputs) > 0 && parts[at].Shards == 1 && parts[at].Target == 0 && parts[at].Needs == nil
	}
	distinct := slices.Compact(slices.Sorted(slices.Values(needs)))
	if len(needs) == 0 || len(needs) > maximumNeeds || len(distinct) != len(needs) || slices.ContainsFunc(needs, func(name string) bool { return !preparing(name) }) {
		broken.add(entry+".needs", "1 to 4 unique names of parts declared before this one, each with outputs, one shard and no needs of its own")
	}
}
