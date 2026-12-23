package execute

import (
	"encoding/json"
	"sync"

	"github.com/govengers/builder/internal/cgroup"
	"github.com/govengers/builder/internal/model"
)

// Load reads what the sandbox's cgroup has counted so far (B133).
func (c Cgroups) Load(containerID string) cgroup.Counters {
	return cgroup.ReadCounters(func(name string) string { return c.text(containerID, name) })
}

// text is a cgroup file's content, empty when it cannot be read.
func (c Cgroups) text(containerID, name string) string {
	data, err := c.read(containerID, name)
	if err != nil {
		return ""
	}
	return string(data)
}

// loadOf is the counters as a run carries them: a figure nobody told is left out.
func loadOf(counters cgroup.Counters) model.Load {
	known := func(value int64) *int64 {
		if value == cgroup.Unknown {
			return nil
		}
		return &value
	}
	return model.Load{
		UsageMicros: known(counters.UsageMicros), ThrottledMicros: known(counters.ThrottledMicros),
		Periods: known(counters.Periods), ThrottledPeriods: known(counters.ThrottledPeriods),
		CPUSomeMicros: known(counters.CPUSomeMicros), CPUFullMicros: known(counters.CPUFullMicros),
		MemorySomeMicros: known(counters.MemorySomeMicros), MemoryFullMicros: known(counters.MemoryFullMicros),
		IOSomeMicros: known(counters.IOSomeMicros), IOFullMicros: known(counters.IOFullMicros),
		MemoryPeakBytes: known(counters.MemoryPeakBytes),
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
