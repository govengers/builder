package agent

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
)

// The compiles side by side are bound by the sandbox's processors and by its memory beside the
// tmpfs, which counts into it (B120).
func TestTheCompileWorkersFitTheSandbox(t *testing.T) {
	t.Parallel()
	const gibibyte = 1 << 30
	for name, sandbox := range map[string]struct {
		limits  execute.Limits
		workers int
	}{
		"one processor":            {execute.Limits{CPUs: 1, Memory: 64 * gibibyte}, 1},
		"half of the processors":   {execute.Limits{CPUs: 4, Memory: 64 * gibibyte}, 2},
		"four at most":             {execute.Limits{CPUs: 64, Memory: 64 * gibibyte}, 4},
		"no memory limit":          {execute.Limits{CPUs: 8}, 4},
		"the memory's share":       {execute.Limits{CPUs: 8, Memory: 8 * gibibyte, Tmpfs: 4 * gibibyte}, 2},
		"the tmpfs fills it":       {execute.Limits{CPUs: 8, Memory: 4 * gibibyte, Tmpfs: 4 * gibibyte}, 1},
		"one and a half each, met": {execute.Limits{CPUs: 8, Memory: 6 * gibibyte}, 4},
	} {
		require.Equal(t, sandbox.workers, compileWorkers(sandbox.limits), name)
	}
	require.Equal(t, []string{"/opt/builder/builder", "units", "build"}, buildCommand(1))
	require.Equal(t, []string{"/opt/builder/builder", "units", "build", "--workers=3"}, buildCommand(3))
}
