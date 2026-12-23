package execute_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/cgroup"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runner/protocol"
)

// reports is a command that exits with this status, its runner reporting this of its cgroup.
func reports(status int, word protocol.Evidence) script {
	return func(_ *testing.T, fake *fakeRunner) {
		fake.started()
		fake.send(protocol.Exited{Status: status, At: time.Now(), Evidence: word})
		fake.echo()
	}
}

// Without a cgroup of the sandbox on its host the agent takes the runner's word (B148): a kill
// and a figure nobody read are never green.
func TestTheRunnersWordDecidesWhereTheHostReadsNoCgroup(t *testing.T) {
	t.Parallel()
	const unknown = protocol.Unknown
	for name, test := range map[string]struct {
		status  int
		word    protocol.Evidence
		verdict model.Verdict
		summary string
	}{
		"alone and never killed":   {0, protocol.Evidence{Processes: 1}, model.VerdictGreen, ""},
		"a red command":            {1, protocol.Evidence{Processes: 1}, model.VerdictRed, ""},
		"a kill":                   {0, protocol.Evidence{Processes: 1, OOMKills: 1}, model.VerdictErrored, execute.SummaryKilledForMemory},
		"kills not read":           {0, protocol.Evidence{Processes: 1, OOMKills: unknown}, model.VerdictErrored, execute.SummaryMemoryMissing},
		"kills not read, red":      {1, protocol.Evidence{Processes: 1, OOMKills: unknown}, model.VerdictErrored, execute.SummaryMemoryMissing},
		"a process is left":        {0, protocol.Evidence{Processes: 2}, model.VerdictGreen, ""},
		"processes not read":       {0, protocol.Evidence{Processes: unknown}, model.VerdictGreen, ""},
		"nothing read of a cgroup": {0, protocol.Evidence{Processes: unknown, OOMKills: unknown}, model.VerdictErrored, execute.SummaryMemoryMissing},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result, runtime, _ := executesOn(t, time.Minute, reports(test.status, test.word), func(f *fakeRuntime) {
				f.options = func(options execute.Options) execute.Options {
					options.Cgroups, options.Evidence = nil, execute.RunnersWord{}
					return options
				}
			})

			require.Equal(t, test.verdict, result.Outcome.Verdict, result.Outcome.Summary)
			assert.Equal(t, test.summary, result.Outcome.Summary)
			assert.Equal(t, test.word.Processes != 1, runtime.killed, "the slow path")
			require.NotNil(t, result.Load)
		})
	}
}

// Where the host reads the cgroup, the runner's word counts for nothing.
func TestTheHostsReadingIsNotTheRunnersToChange(t *testing.T) {
	t.Parallel()
	killed, _, _ := executes(t, time.Minute, func(t *testing.T, fake *fakeRunner) {
		fake.started()
		fake.setKills(1)
		reports(0, protocol.Evidence{Processes: 1})(t, fake)
	})
	assert.Equal(t, execute.SummaryKilledForMemory, killed.Outcome.Summary)

	clean, _, _ := executes(t, time.Minute, reports(0, protocol.Evidence{Processes: 7, OOMKills: 3}))
	assert.Equal(t, model.VerdictGreen, clean.Outcome.Verdict, clean.Outcome.Summary)
}

// Without a cgroup of the sandbox on its host the load is what the runner counted (B133): a
// counter it could not read is left out.
func TestTheLoadOfAPodIsTheRunnersCount(t *testing.T) {
	t.Parallel()
	counted := cgroup.Uncounted()
	counted.UsageMicros, counted.ThrottledMicros, counted.MemoryPeakBytes = 2_500_000, 0, 1<<20
	word := protocol.Evidence{Processes: 1, Load: protocol.Load(counted)}

	result, _, _ := executesOn(t, time.Minute, reports(0, word), func(f *fakeRuntime) {
		f.options = func(options execute.Options) execute.Options {
			options.Cgroups, options.Evidence = nil, execute.RunnersWord{}
			return options
		}
	})

	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	require.NotNil(t, result.Load)
	require.Equal(t, int64(2_500_000), *result.Load.UsageMicros)
	require.Equal(t, int64(0), *result.Load.ThrottledMicros)
	require.Equal(t, int64(1<<20), *result.Load.MemoryPeakBytes)
	require.Nil(t, result.Load.Periods)
	require.NotNil(t, result.Load.CPULimit)
}
