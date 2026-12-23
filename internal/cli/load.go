package cli

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// A green run says its load (B133) when it was throttled in more than throttledWorthSaying
// percent of the scheduler's periods, or waited for one thing for more than a waitWorthSaying-th
// of its command's time.
const (
	throttledWorthSaying = 10
	waitWorthSaying      = 10
)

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
	if load.ThrottledPercent != nil {
		parts = append(parts, fmt.Sprintf("throttled in %.0f%% of periods", *load.ThrottledPercent))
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
	if load.Neighbours != nil {
		parts = append(parts, fmt.Sprintf("neighbours %d", *load.Neighbours))
	}
	if load.MemoryPeakBytes != nil {
		part := "memory peak " + gibibytes(*load.MemoryPeakBytes)
		if load.MemoryLimitBytes != nil {
			part += " of " + gibibytes(*load.MemoryLimitBytes)
		}
		parts = append(parts, part)
	}
	if len(parts) == 0 {
		return ""
	}
	return "load: " + strings.Join(parts, "  ")
}

// slowedByLoad says whether the CPU limit held the command back in enough of its periods, or it
// waited for a CPU, memory or IO for long enough of its time (never, when its time is unknown).
func slowedByLoad(run Run) bool {
	load := run.Load
	if load.ThrottledPercent != nil && *load.ThrottledPercent > throttledWorthSaying {
		return true
	}
	var command time.Duration
	for _, stage := range run.StageDurations {
		if stage.Stage == "command" {
			command = time.Duration(stage.Milliseconds) * time.Millisecond
		}
	}
	if command <= 0 {
		return false
	}
	for _, wait := range []*float64{load.CPUWaitSeconds, load.MemoryWaitSeconds, load.IOWaitSeconds} {
		// the server's seconds are whole microseconds: compared as such, so a tenth is not over a tenth
		if wait != nil && time.Duration(math.Round(*wait*1e6))*time.Microsecond*waitWorthSaying > command {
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
