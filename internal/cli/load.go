package cli

import (
	"fmt"
	"strings"
	"time"
)

// loadWorthSaying is the share of the command's time a green run has to be throttled or waiting
// for one thing before its load is said (B133).
const loadWorthSaying = 0.1

// loadLine is the line about the load on a run's command, after its verdict line (B133): always
// for a run that is not green (red, timed out, errored), for a green one only when the load
// slowed it; empty when nothing is to say.
func loadLine(run Run) string {
	load := run.Load
	if load == nil || run.Verdict == "" || (run.Verdict == VerdictGreen && !slowedByLoad(run)) {
		return ""
	}
	var parts []string
	if load.CPUSeconds != nil {
		part := "cpu " + seconds(*load.CPUSeconds)
		if load.CPULimit != nil {
			part += fmt.Sprintf(" (limit %g cpus)", *load.CPULimit)
		}
		parts = append(parts, part)
	}
	if load.ThrottledSeconds != nil {
		part := "throttled " + seconds(*load.ThrottledSeconds)
		if load.ThrottledPercent != nil {
			part += fmt.Sprintf(" (%.0f%% of periods)", *load.ThrottledPercent)
		}
		parts = append(parts, part)
	}
	var waits []string
	for _, wait := range []struct {
		name    string
		seconds *float64
	}{{"cpu", load.CPUWaitSeconds}, {"memory", load.MemoryWaitSeconds}, {"io", load.IOWaitSeconds}} {
		if wait.seconds != nil {
			waits = append(waits, wait.name+" "+seconds(*wait.seconds))
		}
	}
	if len(waits) > 0 {
		parts = append(parts, "waited for "+strings.Join(waits, ", "))
	}
	if load.MemoryPeakBytes != nil {
		part := "memory peak " + gibibytes(*load.MemoryPeakBytes)
		if load.MemoryLimitBytes != nil {
			part += " of " + gibibytes(*load.MemoryLimitBytes)
		}
		parts = append(parts, part)
	}
	if load.Neighbours != nil {
		parts = append(parts, fmt.Sprintf("neighbours %d", *load.Neighbours))
	}
	if len(parts) == 0 {
		return ""
	}
	return "load: " + strings.Join(parts, "  ")
}

// slowedByLoad says whether the command was throttled, or waited for a CPU, memory or IO, for
// more than loadWorthSaying of its time; false when its time is unknown.
func slowedByLoad(run Run) bool {
	var command float64
	for _, stage := range run.StageDurations {
		if stage.Stage == "command" {
			command = (time.Duration(stage.Milliseconds) * time.Millisecond).Seconds()
		}
	}
	if command <= 0 {
		return false
	}
	load := run.Load
	for _, lost := range []*float64{load.ThrottledSeconds, load.CPUWaitSeconds, load.MemoryWaitSeconds, load.IOWaitSeconds} {
		if lost != nil && *lost > loadWorthSaying*command {
			return true
		}
	}
	return false
}

func seconds(value float64) string {
	return roundDuration(time.Duration(value * float64(time.Second))).String()
}

func gibibytes(bytes int64) string {
	return fmt.Sprintf("%.1f GiB", float64(bytes)/(1<<30))
}
