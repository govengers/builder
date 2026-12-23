package execute_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

// The files of a sandbox's cgroup as a kernel writes them.
var recordedCgroup = map[string]string{
	"cpu.stat":        "usage_usec 2500000\nuser_usec 2000000\nsystem_usec 500000\nnr_periods 40\nnr_throttled 4\nthrottled_usec 300000\nnr_bursts 0\nburst_usec 0\n",
	"cpu.pressure":    "some avg10=1.50 avg60=0.40 avg300=0.10 total=900000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=100000\n",
	"memory.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=7000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=5000\n",
	"io.pressure":     "some avg10=0.00 avg60=0.00 avg300=0.00 total=30000\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=20000\n",
	"memory.peak":     "104857600\n",
}

func writeCgroup(t *testing.T, scope string, files map[string]string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(scope, 0o750))
	for name, content := range files {
		require.NoError(t, os.WriteFile(filepath.Join(scope, name), []byte(content), 0o600))
	}
}

// The load is read from the sandbox's cgroup files (B133); a missing file, an old kernel's
// missing memory.peak or full line, or a field that is no number leaves its figure unknown.
func TestTheLoadIsReadFromTheCgroup(t *testing.T) {
	t.Parallel()
	cgroups := execute.Cgroups{Root: t.TempDir()}
	writeCgroup(t, cgroups.Path("abc"), recordedCgroup)
	require.Equal(t, model.Load{
		UsageMicros: new(int64(2500000)), ThrottledMicros: new(int64(300000)), Periods: new(int64(40)), ThrottledPeriods: new(int64(4)),
		CPUSomeMicros: new(int64(900000)), CPUFullMicros: new(int64(100000)), MemorySomeMicros: new(int64(7000)),
		MemoryFullMicros: new(int64(5000)), IOSomeMicros: new(int64(30000)), IOFullMicros: new(int64(20000)),
		MemoryPeakBytes: new(int64(104857600)),
	}, cgroups.Load("abc"))

	writeCgroup(t, cgroups.Path("old"), map[string]string{
		"cpu.stat":     "usage_usec 10\nthrottled_usec many\n",
		"cpu.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=3\n\n",
	})
	require.Equal(t, model.Load{UsageMicros: new(int64(10)), CPUSomeMicros: new(int64(3))}, cgroups.Load("old"))
	require.Equal(t, model.Load{}, cgroups.Load("gone"))
}

// The load of a command is the difference of two readings, never below 0, unknown when either
// lacks a figure; the memory peak is the later one's.
func TestTheLoadOfACommandIsADifference(t *testing.T) {
	t.Parallel()
	baseline := model.Load{UsageMicros: new(int64(100)), ThrottledMicros: new(int64(50)), Periods: new(int64(3)), MemoryPeakBytes: new(int64(9))}
	end := model.Load{UsageMicros: new(int64(400)), ThrottledMicros: new(int64(20)), CPUSomeMicros: new(int64(8)), MemoryPeakBytes: new(int64(5))}
	require.Equal(t, model.Load{UsageMicros: new(int64(300)), ThrottledMicros: new(int64(0)), MemoryPeakBytes: new(int64(5))},
		execute.LoadSince(baseline, end))
}

// A command's neighbours are the most other executions present at any moment of its watch.
func TestTheNeighboursAreTheMostAtOnce(t *testing.T) {
	t.Parallel()
	var neighbours execute.Neighbourhood
	neighbours.Enter()()
	leave := neighbours.Enter()
	alone := neighbours.Watch()
	require.Equal(t, 0, alone())

	stop := neighbours.Watch()
	first, second := neighbours.Enter(), neighbours.Enter()
	first()
	second()
	neighbours.Enter()()
	require.Equal(t, 2, stop(), "two at once, a third one alone later")
	leave()
}

// An execution reports what its cgroup counted between the job and `exited`, its limits and its
// neighbours (B133).
func TestAnExecutionMeasuresTheLoadOfItsCommand(t *testing.T) {
	t.Parallel()
	result, _, _ := executesOn(t, time.Minute, func(t *testing.T, runner *fakeRunner) {
		runner.started()
		writeCgroup(t, runner.scope, map[string]string{
			"cpu.stat":     "usage_usec 9000000\nnr_periods 100\nnr_throttled 80\nthrottled_usec 4000000\n",
			"cpu.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=5000000\n",
			"memory.peak":  "2048\n",
		})
		runner.exited(1)
		runner.echo()
	}, func(runtime *fakeRuntime) {
		runtime.atStart = map[string]string{
			"cpu.stat":     "usage_usec 1000000\nnr_periods 10\nnr_throttled 0\nthrottled_usec 0\n",
			"cpu.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=1000000\n",
		}
	})
	require.Equal(t, model.VerdictRed, result.Outcome.Verdict)
	want := &model.Load{
		UsageMicros: new(int64(8000000)), ThrottledMicros: new(int64(4000000)), Periods: new(int64(90)), ThrottledPeriods: new(int64(80)),
		CPUSomeMicros: new(int64(4000000)), MemoryPeakBytes: new(int64(2048)),
		CPULimit: new(2.0), MemoryLimitBytes: new(int64(1 << 30)), Neighbours: new(int64(0)),
	}
	require.Equal(t, want, result.Load)
	var sent model.Load
	require.NoError(t, json.Unmarshal(result.LoadJSON(), &sent))
	require.Equal(t, *want, sent)
}

// A command that never reported its end has no load.
func TestAnExecutionWithoutExitedHasNoLoad(t *testing.T) {
	t.Parallel()
	result, _, _ := executes(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		_ = runner.connection.Close()
	})
	require.Nil(t, result.Load)
	require.Nil(t, result.LoadJSON())
}

// secondReading runs during at the second reading of a cgroup, the one after `exited`.
type secondReading struct {
	execute.CgroupReader
	readings atomic.Int32
	during   func()
}

func (r *secondReading) Load(containerID string) model.Load {
	if r.readings.Add(1) == 2 {
		r.during()
	}
	return r.CgroupReader.Load(containerID)
}

// An execution that comes while the last reading is taken, after the command ended, is no
// neighbour of it.
func TestAnExecutionAfterTheCommandsEndIsNoNeighbour(t *testing.T) {
	t.Parallel()
	result, _, _ := executesOn(t, time.Minute, func(_ *testing.T, runner *fakeRunner) {
		runner.started()
		runner.exited(0)
		runner.echo()
	}, func(runtime *fakeRuntime) {
		runtime.options = func(options execute.Options) execute.Options {
			options.Cgroups = &secondReading{CgroupReader: options.Cgroups, during: func() {
				late := runtime.executor().Execute(t.Context(), execute.Assignment{ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: missingImage})
				assert.NoError(t, late.Release(t.Context()))
			}}
			return options
		}
	})
	require.NotNil(t, result.Load)
	require.Equal(t, int64(0), *result.Load.Neighbours)
}
