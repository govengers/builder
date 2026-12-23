package cgroup

import (
	"strconv"
	"strings"
)

// Unknown is a figure a cgroup did not tell: never 0, which would be a count.
const Unknown = -1

// Counters is what a cgroup counted for its whole life (B133): cpu.stat, the totals of the three
// pressure files and memory.peak, each Unknown where it could not be read. The agent reads a
// sandbox's on its host, a runner its own (B148), so the names are those of the runner's frame.
type Counters struct {
	UsageMicros      int64 `json:"usageMicros"`
	ThrottledMicros  int64 `json:"throttledMicros"`
	Periods          int64 `json:"periods"`
	ThrottledPeriods int64 `json:"throttledPeriods"`
	CPUSomeMicros    int64 `json:"cpuSomeMicros"`
	CPUFullMicros    int64 `json:"cpuFullMicros"`
	MemorySomeMicros int64 `json:"memorySomeMicros"`
	MemoryFullMicros int64 `json:"memoryFullMicros"`
	IOSomeMicros     int64 `json:"ioSomeMicros"`
	IOFullMicros     int64 `json:"ioFullMicros"`
	MemoryPeakBytes  int64 `json:"memoryPeakBytes"`
}

// ReadCounters reads the counters out of the files text answers, empty for one that cannot be
// read. A file or a field that is missing or no number is Unknown, never an error: the figures
// decide nothing about a run.
func ReadCounters(text func(name string) string) Counters {
	counters := Uncounted()
	for line := range strings.Lines(text("cpu.stat")) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch name {
		case "usage_usec":
			counters.UsageMicros = count(value)
		case "throttled_usec":
			counters.ThrottledMicros = count(value)
		case "nr_periods":
			counters.Periods = count(value)
		case "nr_throttled":
			counters.ThrottledPeriods = count(value)
		}
	}
	counters.CPUSomeMicros, counters.CPUFullMicros = stalls(text("cpu.pressure"))
	counters.MemorySomeMicros, counters.MemoryFullMicros = stalls(text("memory.pressure"))
	counters.IOSomeMicros, counters.IOFullMicros = stalls(text("io.pressure"))
	counters.MemoryPeakBytes = count(strings.TrimSpace(text("memory.peak")))
	return counters
}

// Uncounted is a cgroup that told nothing.
func Uncounted() Counters {
	return Counters{
		UsageMicros: Unknown, ThrottledMicros: Unknown, Periods: Unknown, ThrottledPeriods: Unknown,
		CPUSomeMicros: Unknown, CPUFullMicros: Unknown, MemorySomeMicros: Unknown, MemoryFullMicros: Unknown,
		IOSomeMicros: Unknown, IOFullMicros: Unknown, MemoryPeakBytes: Unknown,
	}
}

// Since is what was counted from baseline to these: each counter's difference, never below 0,
// Unknown when either reading lacks it; the memory peak is the later one's.
func (c Counters) Since(baseline Counters) Counters {
	difference := func(earlier, later int64) int64 {
		if earlier == Unknown || later == Unknown {
			return Unknown
		}
		return max(later-earlier, 0)
	}
	return Counters{
		UsageMicros:      difference(baseline.UsageMicros, c.UsageMicros),
		ThrottledMicros:  difference(baseline.ThrottledMicros, c.ThrottledMicros),
		Periods:          difference(baseline.Periods, c.Periods),
		ThrottledPeriods: difference(baseline.ThrottledPeriods, c.ThrottledPeriods),
		CPUSomeMicros:    difference(baseline.CPUSomeMicros, c.CPUSomeMicros),
		CPUFullMicros:    difference(baseline.CPUFullMicros, c.CPUFullMicros),
		MemorySomeMicros: difference(baseline.MemorySomeMicros, c.MemorySomeMicros),
		MemoryFullMicros: difference(baseline.MemoryFullMicros, c.MemoryFullMicros),
		IOSomeMicros:     difference(baseline.IOSomeMicros, c.IOSomeMicros),
		IOFullMicros:     difference(baseline.IOFullMicros, c.IOFullMicros),
		MemoryPeakBytes:  c.MemoryPeakBytes,
	}
}

// stalls reads a pressure file's two totals: the lines "some ... total=N" and "full ... total=N".
func stalls(pressure string) (some, full int64) {
	some, full = Unknown, Unknown
	for line := range strings.Lines(pressure) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		for _, field := range fields[1:] {
			total, found := strings.CutPrefix(field, "total=")
			switch {
			case found && fields[0] == "some":
				some = count(total)
			case found && fields[0] == "full":
				full = count(total)
			}
		}
	}
	return some, full
}

// count is a counter's value, Unknown when it is none.
func count(text string) int64 {
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 {
		return Unknown
	}
	return value
}
