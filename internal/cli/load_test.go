package cli

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
)

// The line about a run's load (B133): every run that is not green says it, a green one only when
// it was throttled in more than a tenth of its periods or waited for more than a tenth of its
// command's time; an unknown figure is left out.
func TestTheLoadLine(t *testing.T) {
	t.Parallel()
	full := api.RunLoad{
		CPUSeconds: new(18.5), CPULimit: new(2.0), ThrottledPercent: new(45.0),
		CPUWaitSeconds: new(0.3), MemoryWaitSeconds: new(0.0), IOWaitSeconds: new(0.4),
		MemoryPeakBytes: new(int64(3 << 29)), MemoryLimitBytes: new(int64(4 << 30)), Neighbours: new(int64(2)),
	}
	quiet := api.RunLoad{ThrottledPercent: new(10.0), CPUWaitSeconds: new(1.0), MemoryWaitSeconds: new(1.0), IOWaitSeconds: new(1.0), Neighbours: new(int64(0))}
	command := []StageDuration{{Stage: "command", Milliseconds: 10_000}}
	const line = "load: cpu 18.5s (limit 2 cpus)  throttled in 45% of periods  waited for cpu 300ms, memory 0s, io 400ms  neighbours 2  memory peak 1.5 GiB of 4.0 GiB"
	for name, test := range map[string]struct {
		run  Run
		want string
	}{
		"red":                        {Run{Verdict: VerdictRed, Load: &full}, line},
		"errored":                    {Run{Verdict: VerdictErrored, Load: &full}, line},
		"green and throttled":        {Run{Verdict: VerdictGreen, Load: &full, StageDurations: command}, line},
		"green and quiet":            {Run{Verdict: VerdictGreen, Load: &quiet, StageDurations: command}, ""},
		"green without its time":     {Run{Verdict: VerdictGreen, Load: &quiet}, ""},
		"green, throttled alone":     {Run{Verdict: VerdictGreen, Load: &api.RunLoad{ThrottledPercent: new(10.5)}}, "load: throttled in 10% of periods"},
		"green, waited a tenth":      {Run{Verdict: VerdictGreen, Load: &api.RunLoad{CPUWaitSeconds: new(0.035)}, StageDurations: []StageDuration{{Stage: "command", Milliseconds: 350}}}, ""},
		"green that waited for io":   {Run{Verdict: VerdictGreen, Load: &api.RunLoad{IOWaitSeconds: new(1.5)}, StageDurations: command}, "load: waited for io 1.5s"},
		"red, figures unknown":       {Run{Verdict: VerdictRed, Load: &api.RunLoad{Neighbours: new(int64(0))}}, "load: neighbours 0"},
		"red, nothing known":         {Run{Verdict: VerdictRed, Load: &api.RunLoad{}}, ""},
		"no load":                    {Run{Verdict: VerdictRed}, ""},
		"cancelled, without verdict": {Run{Load: &full}, ""},
	} {
		require.Equal(t, test.want, loadLine(test.run), name)
	}
}
