package execute_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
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
			assert.Nil(t, result.Load, "the runner reports no load")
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

// Where the evidence is the runner's there are no cgroups of this host to prove at the agent's start, and no runtime
// that would have to name a driver.
func TestTheStartNeedsNoHostCgroupsForTheRunnersWord(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	runtime := &fakeRuntime{t: t}
	executor, err := execute.New(execute.Options{
		DataDirectory: data, Shutdown: context.Background(), Instance: "instance-1", RunnerBinary: "builder", Runtime: runtime,
		Evidence: execute.RunnersWord{}, Logs: logsOf(t, data), Checkout: func(context.Context, execute.Assignment, string) error { return nil },
	})
	require.NoError(t, err)

	require.NoError(t, executor.ProveCgroups(t.Context(), "example.com/agent:1", "sha256:agent"))
}
