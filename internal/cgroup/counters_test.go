package cgroup_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cgroup"
)

// The counters as a kernel writes them.
var recorded = map[string]string{
	"cpu.stat":        "usage_usec 2500000\nuser_usec 2000000\nsystem_usec 500000\nnr_periods 40\nnr_throttled 4\nthrottled_usec 300000\nnr_bursts 0\nburst_usec 0\n",
	"cpu.pressure":    "some avg10=1.50 avg60=0.40 avg300=0.10 total=900000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=100000\n",
	"memory.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=7000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=5000\n",
	"io.pressure":     "some avg10=0.00 avg60=0.00 avg300=0.00 total=30000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=20000\n",
	"memory.peak":     "104857600\n",
}

func read(files map[string]string) cgroup.Counters {
	return cgroup.ReadCounters(func(name string) string { return files[name] })
}

// A missing file, an old kernel's missing memory.peak or full line, or a field that is no number
// leaves its counter unknown.
func TestTheCountersAreReadFromTheCgroupsFiles(t *testing.T) {
	t.Parallel()
	require.Equal(t, cgroup.Counters{
		UsageMicros: 2500000, ThrottledMicros: 300000, Periods: 40, ThrottledPeriods: 4,
		CPUSomeMicros: 900000, CPUFullMicros: 100000, MemorySomeMicros: 7000, MemoryFullMicros: 5000,
		IOSomeMicros: 30000, IOFullMicros: 20000, MemoryPeakBytes: 104857600,
	}, read(recorded))

	expected := cgroup.Uncounted()
	expected.UsageMicros, expected.CPUSomeMicros = 10, 3
	require.Equal(t, expected, read(map[string]string{
		"cpu.stat":     "usage_usec 10\nthrottled_usec many\n",
		"cpu.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=3\n\n",
	}))
	require.Equal(t, cgroup.Uncounted(), read(nil))
}

// What a command counted is the difference of two readings, never below 0, unknown when either
// lacks a counter; the memory peak is the later one's.
func TestWhatACommandCountedIsADifference(t *testing.T) {
	t.Parallel()
	baseline := cgroup.Uncounted()
	baseline.UsageMicros, baseline.ThrottledMicros, baseline.Periods, baseline.MemoryPeakBytes = 100, 50, 3, 9
	end := cgroup.Uncounted()
	end.UsageMicros, end.ThrottledMicros, end.CPUSomeMicros, end.MemoryPeakBytes = 400, 20, 8, 5
	expected := cgroup.Uncounted()
	expected.UsageMicros, expected.ThrottledMicros, expected.MemoryPeakBytes = 300, 0, 5
	require.Equal(t, expected, end.Since(baseline))
}
