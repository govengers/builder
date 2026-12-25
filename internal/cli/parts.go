package cli

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/govengers/builder/pkg/api"
)

// The parts of a split run (design B135, B136): `log --part` follows one, and the table after a
// split run's verdict has a line for each.

// partName is a part as --part names it and the table shows it: "lint", or "unit/2" for the second
// shard of unit.
func partName(part Run) string {
	if part.ShardIndex == nil || part.ShardTotal != nil && *part.ShardTotal == 1 {
		return part.Part
	}
	return part.Part + "/" + strconv.Itoa(*part.ShardIndex)
}

// findPart answers the run of the part name names: "<part>/<shard>", or "<part>" alone for a part
// of one shard.
func findPart(runID string, parts []Run, name string) (string, error) {
	var shards, all []string
	for _, part := range parts {
		if partName(part) == name {
			return part.ID, nil
		}
		if part.Part == name {
			shards = append(shards, partName(part))
		}
		all = append(all, partName(part))
	}
	switch {
	case len(parts) == 0:
		return "", fmt.Errorf("run %s has no parts: it is not split, or its parts are not queued yet", runID)
	case len(shards) > 0:
		return "", fmt.Errorf("part %s of run %s runs in shards; name one of: %s", name, runID, strings.Join(shards, ", "))
	}
	return "", fmt.Errorf("run %s has no part %s; its parts are: %s", runID, name, strings.Join(all, ", "))
}

// part answers the run of the part of runID that name names.
func (l logVerb) part(ctx context.Context, runID, name string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("--%s needs a part: <name> or <name>/<shard>", flagPart)
	}
	var parts []Run
	err := l.lookUp(ctx, runID, func(ctx context.Context) (err error) {
		parts, err = beside(ctx, func(ctx context.Context) ([]Run, error) { return l.api.RunParts(ctx, runID) })
		return err
	})
	if err != nil {
		return "", fmt.Errorf("read the parts of run %s: %w%s", runID, err, l.followAgain(err))
	}
	return findPart(runID, parts, name)
}

// partsOfEnded are the parts of an ended split run, none for any other run. A failed read is said
// and the run's verdict stands. unread is the failed read of the run itself: whether it is split is
// not known then, so its parts are asked for, and a run that is not split has none.
func partsOfEnded(ctx context.Context, api API, output reporter, run Run, unread error) []Run {
	if unread != nil {
		output.runUnread(run.ID, unread)
	} else if !run.Split {
		return nil
	}
	parts, err := api.RunParts(ctx, run.ID)
	if err != nil {
		output.partsUnread(run.ID, err)
		return nil
	}
	return parts
}

// stageTime is the time the run spent in the stage, nil where it did not pass it.
func stageTime(run Run, stage string) *time.Duration {
	for _, duration := range run.StageDurations {
		if duration.Stage == stage {
			return new(time.Duration(duration.Milliseconds) * time.Millisecond)
		}
	}
	return nil
}

// The stages of B8 the table shows of a part.
const (
	stageQueue   = "queue"
	stageCommand = "command"
)

// partTable is one aligned line per part, in declared order, under a heading; none without parts.
// The agent's column is there only when an agent ran one.
func partTable(declared []api.RecipePart, parts []Run) []string {
	if len(parts) == 0 {
		return nil
	}
	rows := [][]string{{"part", "verdict", "command", "waited", "agent", ""}}
	onAgents := false
	for _, part := range parts {
		verdict := verdictWord(part)
		if verdict == "" {
			verdict = string(part.State)
		}
		note := ""
		if part.Replayed {
			note = "from the record"
		}
		onAgents = onAgents || part.AgentID != ""
		rows = append(rows, []string{partName(part), verdict, timeCell(stageTime(part, stageCommand)), timeCell(stageTime(part, stageQueue)), dash(part.AgentID), note})
	}
	for _, never := range unrunFollowers(declared, parts) {
		rows = append(rows, []string{never.name, "not run", "-", "-", "-", never.reason})
	}
	widths := make([]int, len(rows[0]))
	for _, row := range rows {
		for column, cell := range row {
			widths[column] = max(widths[column], len(cell))
		}
	}
	const agentColumn = 4
	lines := make([]string, 0, len(rows))
	for _, row := range rows {
		line := ""
		for column, cell := range row {
			switch {
			case column == agentColumn && !onAgents:
			case column == 2 || column == 3: // times end where their heading does
				line += fmt.Sprintf("  %*s", widths[column], cell)
			default:
				line += fmt.Sprintf("  %-*s", widths[column], cell)
			}
		}
		lines = append(lines, strings.TrimRight(line, " "))
	}
	return lines
}

// unrunPart is a declared part that needs others and has no run (design B168), and why.
type unrunPart struct{ name, reason string }

// unrunFollowers are those of a split run that ended, each with the first of its needs that ended
// other than green, as the server names it; else the run's summary says.
func unrunFollowers(declared []api.RecipePart, parts []Run) []unrunPart {
	named := func(name string) []Run {
		return slices.DeleteFunc(slices.Clone(parts), func(part Run) bool { return part.Part != name })
	}
	var unrun []unrunPart
	for _, part := range declared {
		if len(part.Needs) == 0 || len(named(part.Name)) > 0 {
			continue
		}
		reason := "see the summary"
		for _, need := range part.Needs {
			runs := named(need)
			if len(runs) == 0 || runs[0].State != RunStateFinished && runs[0].State != RunStateCancelled || runs[0].Verdict == VerdictGreen {
				continue
			}
			reason = need + " is " + cmp.Or(verdictWord(runs[0]), string(runs[0].State))
			break
		}
		unrun = append(unrun, unrunPart{name: part.Name, reason: reason})
	}
	return unrun
}

func timeCell(duration *time.Duration) string {
	if duration == nil {
		return "-"
	}
	return roundDuration(*duration).String()
}

func dash(value string) string {
	if value == "" {
		return "-"
	}
	return value
}

// partEvent is the `part` event of a split run's part (docs/cli.md).
func partEvent(parent string, part Run) map[string]any {
	milliseconds := func(duration *time.Duration) any {
		if duration == nil {
			return nil
		}
		return duration.Milliseconds()
	}
	return map[string]any{
		"event": "part", "run": part.ID, "parentRun": parent, "part": part.Part, "shardIndex": part.ShardIndex, "shardTotal": part.ShardTotal,
		"state": part.State, "verdict": nullable(string(part.Verdict)), "exitCode": part.ExitCode, "timedOut": part.TimedOut, "summary": part.Summary,
		"commandMs": milliseconds(stageTime(part, stageCommand)), "queueMs": milliseconds(stageTime(part, stageQueue)),
		"agent": nullable(part.AgentID), "replayed": part.Replayed, "sourceRun": nullable(part.SourceRun), "stages": stagesOrEmpty(part.StageDurations),
	}
}
