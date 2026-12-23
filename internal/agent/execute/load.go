package execute

import (
	"encoding/json"
	"strconv"
	"strings"
	"sync"

	"github.com/govengers/builder/internal/model"
)

// Load reads what the sandbox's cgroup has counted so far (B133): cpu.stat, the totals of the
// three pressure files and memory.peak. A file or a field that is missing or no number is nil,
// never an error: the figures decide nothing about the run.
func (c Cgroups) Load(containerID string) model.Load {
	var load model.Load
	for line := range strings.Lines(c.text(containerID, "cpu.stat")) {
		name, value, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch name {
		case "usage_usec":
			load.UsageMicros = count(value)
		case "throttled_usec":
			load.ThrottledMicros = count(value)
		case "nr_periods":
			load.Periods = count(value)
		case "nr_throttled":
			load.ThrottledPeriods = count(value)
		}
	}
	load.CPUSomeMicros, load.CPUFullMicros = stalls(c.text(containerID, "cpu.pressure"))
	load.MemorySomeMicros, load.MemoryFullMicros = stalls(c.text(containerID, "memory.pressure"))
	load.IOSomeMicros, load.IOFullMicros = stalls(c.text(containerID, "io.pressure"))
	load.MemoryPeakBytes = count(strings.TrimSpace(c.text(containerID, "memory.peak")))
	return load
}

// text is a cgroup file's content, empty when it cannot be read.
func (c Cgroups) text(containerID, name string) string {
	data, err := c.read(containerID, name)
	if err != nil {
		return ""
	}
	return string(data)
}

// stalls reads a pressure file's two totals: the lines "some ... total=N" and "full ... total=N".
func stalls(pressure string) (some, full *int64) {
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

// count is a counter's value, nil when it is none.
func count(text string) *int64 {
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil || value < 0 {
		return nil
	}
	return &value
}

// loadSince is what the cgroup counted from baseline to end: each counter's difference, never
// below 0, unknown when either reading lacks it; the memory peak is the end's.
func loadSince(baseline, end model.Load) model.Load {
	difference := func(earlier, later *int64) *int64 {
		if earlier == nil || later == nil {
			return nil
		}
		return new(max(*later-*earlier, 0))
	}
	return model.Load{
		UsageMicros:      difference(baseline.UsageMicros, end.UsageMicros),
		ThrottledMicros:  difference(baseline.ThrottledMicros, end.ThrottledMicros),
		Periods:          difference(baseline.Periods, end.Periods),
		ThrottledPeriods: difference(baseline.ThrottledPeriods, end.ThrottledPeriods),
		CPUSomeMicros:    difference(baseline.CPUSomeMicros, end.CPUSomeMicros),
		CPUFullMicros:    difference(baseline.CPUFullMicros, end.CPUFullMicros),
		MemorySomeMicros: difference(baseline.MemorySomeMicros, end.MemorySomeMicros),
		MemoryFullMicros: difference(baseline.MemoryFullMicros, end.MemoryFullMicros),
		IOSomeMicros:     difference(baseline.IOSomeMicros, end.IOSomeMicros),
		IOFullMicros:     difference(baseline.IOFullMicros, end.IOFullMicros),
		MemoryPeakBytes:  end.MemoryPeakBytes,
	}
}

// LoadJSON is the load as `finished` carries it, nil when the command's end was not measured.
func (r Result) LoadJSON() json.RawMessage {
	if r.Load == nil {
		return nil
	}
	data, _ := json.Marshal(r.Load) //nolint:errchkjson // numbers from integers and a configured limit
	return data
}

// neighbourhood counts the executions under way, so that each command knows the most others it
// ran beside (B133).
type neighbourhood struct {
	mutex    sync.Mutex
	present  int
	watching map[*watch]struct{}
}

// watch is one command's view of the neighbourhood.
type watch struct{ most int }

// enter counts an execution in until the returned leave.
func (n *neighbourhood) enter() (leave func()) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.present++
	for watched := range n.watching {
		watched.most = max(watched.most, n.present-1)
	}
	return func() {
		n.mutex.Lock()
		defer n.mutex.Unlock()
		n.present--
	}
}

// watch follows, for an execution that entered, the most others present from now until the
// returned stop, which answers it.
func (n *neighbourhood) watch() (stop func() int) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	watched := &watch{most: n.present - 1}
	if n.watching == nil {
		n.watching = map[*watch]struct{}{}
	}
	n.watching[watched] = struct{}{}
	return func() int {
		n.mutex.Lock()
		defer n.mutex.Unlock()
		delete(n.watching, watched)
		return watched.most
	}
}
