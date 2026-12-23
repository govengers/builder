package model

import (
	"encoding/json"
	"fmt"
	"time"
)

// Load is what an agent measured of the load on a run's command (B133): what the sandbox's cgroup
// counted between the job's handoff and the command's end, the sandbox's limits and how many
// other executions the agent ran meanwhile. Numbers only; nil is unknown (a file the host's
// kernel does not have).
type Load struct {
	// CPU time used and throttled away, and of the periods the cgroup ran in, those it was
	// throttled in (cpu.stat).
	UsageMicros      *int64 `json:"usageUsec,omitempty"`
	ThrottledMicros  *int64 `json:"throttledUsec,omitempty"`
	Periods          *int64 `json:"periods,omitempty"`
	ThrottledPeriods *int64 `json:"throttledPeriods,omitempty"`
	// The stall totals of the cgroup's pressure files: some task waited, every task waited.
	CPUSomeMicros    *int64 `json:"cpuSomeUsec,omitempty"`
	CPUFullMicros    *int64 `json:"cpuFullUsec,omitempty"`
	MemorySomeMicros *int64 `json:"memorySomeUsec,omitempty"`
	MemoryFullMicros *int64 `json:"memoryFullUsec,omitempty"`
	IOSomeMicros     *int64 `json:"ioSomeUsec,omitempty"`
	IOFullMicros     *int64 `json:"ioFullUsec,omitempty"`
	// MemoryPeakBytes is memory.peak, of the sandbox's whole life.
	MemoryPeakBytes  *int64   `json:"memoryPeakBytes,omitempty"`
	CPULimit         *float64 `json:"cpuLimit,omitempty"`
	MemoryLimitBytes *int64   `json:"memoryLimitBytes,omitempty"`
	// Neighbours is the most other executions on the agent at any moment of the command.
	Neighbours *int64 `json:"neighbours,omitempty"`
}

// The ceilings of what an agent may report: far above what a host does, far below what overflows
// a sum or a duration.
const (
	loadCPUCeiling        = 4096
	loadMicrosCeiling     = int64(loadCPUCeiling * (24 * time.Hour / time.Microsecond))
	loadPeriodCeiling     = int64(1) << 40
	loadByteCeiling       = int64(1) << 52
	loadNeighboursCeiling = 100_000
)

// ParseLoad reads a `finished`'s load (B133): a number it does not know is left out (a newer
// agent's); a negative one or one over its ceiling is an error; none is nil.
func ParseLoad(raw []byte) (*Load, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil //nolint:nilnil // no load is no error, as a `finished` without stages
	}
	var load Load
	if err := json.Unmarshal(raw, &load); err != nil {
		return nil, fmt.Errorf("an agent's load: %w", err)
	}
	for _, number := range []struct {
		name    string
		value   *int64
		ceiling int64
	}{
		{"usageUsec", load.UsageMicros, loadMicrosCeiling},
		{"throttledUsec", load.ThrottledMicros, loadMicrosCeiling},
		{"periods", load.Periods, loadPeriodCeiling},
		{"throttledPeriods", load.ThrottledPeriods, loadPeriodCeiling},
		{"cpuSomeUsec", load.CPUSomeMicros, loadMicrosCeiling},
		{"cpuFullUsec", load.CPUFullMicros, loadMicrosCeiling},
		{"memorySomeUsec", load.MemorySomeMicros, loadMicrosCeiling},
		{"memoryFullUsec", load.MemoryFullMicros, loadMicrosCeiling},
		{"ioSomeUsec", load.IOSomeMicros, loadMicrosCeiling},
		{"ioFullUsec", load.IOFullMicros, loadMicrosCeiling},
		{"memoryPeakBytes", load.MemoryPeakBytes, loadByteCeiling},
		{"memoryLimitBytes", load.MemoryLimitBytes, loadByteCeiling},
		{"neighbours", load.Neighbours, loadNeighboursCeiling},
	} {
		if number.value != nil && (*number.value < 0 || *number.value > number.ceiling) {
			return nil, fmt.Errorf("an agent's load %s is %d, outside 0 to %d", number.name, *number.value, number.ceiling)
		}
	}
	if load.CPULimit != nil && (*load.CPULimit < 0 || *load.CPULimit > loadCPUCeiling) {
		return nil, fmt.Errorf("an agent's load cpuLimit is %g, outside 0 to %d", *load.CPULimit, loadCPUCeiling)
	}
	return &load, nil
}
