package execute_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

func TestTheVerdictFollowsB88sRule(t *testing.T) {
	t.Parallel()
	read := func(kills int64) execute.MemoryRead { return execute.MemoryRead{Read: true, OOMKills: kills} }
	exited := func(status int) *execute.Exited { return &execute.Exited{Status: status} }
	reason := "no such file"
	for name, test := range map[string]struct {
		evidence execute.Evidence
		verdict  model.Verdict
		summary  string
		code     *int
	}{
		"green":                               {execute.Evidence{Exited: exited(0), Memory: read(0)}, model.VerdictGreen, "", new(0)},
		"red":                                 {execute.Evidence{Exited: exited(1), Memory: read(0)}, model.VerdictRed, "", new(1)},
		"timed out":                           {execute.Evidence{Exited: exited(143), Memory: read(0), TimedOut: true, Timeout: 600 * time.Second}, model.VerdictRed, "timed out after 600 s", new(143)},
		"killed by its counter":               {execute.Evidence{Exited: exited(0), Memory: read(1)}, model.VerdictErrored, execute.SummaryKilledForMemory, nil},
		"killed by the runtime's word":        {execute.Evidence{Exited: exited(137), Memory: read(0), RuntimeOOM: true}, model.VerdictErrored, execute.SummaryKilledForMemory, nil},
		"the cgroup gone":                     {execute.Evidence{Exited: exited(0), Memory: execute.MemoryRead{Gone: true}}, model.VerdictErrored, execute.SummaryRunnerEnded, nil},
		"the cgroup gone, the runtime's word": {execute.Evidence{Exited: exited(0), Memory: execute.MemoryRead{Gone: true}, RuntimeOOM: true}, model.VerdictErrored, execute.SummaryKilledForMemory, nil},
		"the counter unread":                  {execute.Evidence{Exited: exited(0)}, model.VerdictErrored, execute.SummaryMemoryMissing, nil},
		"not started":                         {execute.Evidence{Failed: &reason}, model.VerdictErrored, "the command did not start: no such file", nil},
		"the runner ended":                    {execute.Evidence{}, model.VerdictErrored, execute.SummaryRunnerEnded, nil},
		"the runner ended for memory":         {execute.Evidence{RuntimeOOM: true}, model.VerdictErrored, execute.SummaryKilledForMemory, nil},
		"no exited after the stop":            {execute.Evidence{NoReport: true}, model.VerdictErrored, execute.SummaryNoExitedReport, nil},
		"no started or failed after the job":  {execute.Evidence{NoStart: true}, model.VerdictErrored, execute.SummaryNoStartReport, nil},
		"events lost":                         {execute.Evidence{Exited: exited(0), Memory: read(0), EventsLost: true}, model.VerdictErrored, execute.SummaryEventsLost, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			outcome := execute.Verdict(test.evidence)
			require.Equal(t, test.verdict, outcome.Verdict)
			require.Equal(t, test.summary, outcome.Summary)
			require.Equal(t, test.code, outcome.ExitCode)
			require.Equal(t, test.evidence.TimedOut, outcome.TimedOut)
		})
	}
}
