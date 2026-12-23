package agent

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

// A unit timed out where its binary's own timer ended it: exit status 2 and Go's panic in its
// log, within a line too. A red of the tests, however late, a green one and a command have the
// execution's say (B132). "exit 1 past it" is Codex delta 2, probe 9.
func TestAUnitItsOwnTimerEndedTimedOut(t *testing.T) {
	t.Parallel()
	const panicked = "=== RUN   TestSlow\npanic: test timed out after 1m0s\n\trunning tests:\n"
	red := func(status int) model.Outcome { return model.Outcome{Verdict: model.VerdictRed, ExitCode: &status} }
	for name, test := range map[string]struct {
		log      []string
		outcome  model.Outcome
		command  bool
		timedOut bool
	}{
		"its timer's panic":      {log: []string{panicked}, outcome: red(2), timedOut: true},
		"a panic split in two":   {log: []string{"x\npanic: test ti", "med out after 1s\n"}, outcome: red(2), timedOut: true},
		"behind a line unended":  {log: []string{"working...pap", "panic: test timed out after 1s\n"}, outcome: red(2), timedOut: true},
		"exit 1 past it":         {log: []string{"--- FAIL: TestSlow (61.00s)\nFAIL\n"}, outcome: red(1)},
		"exit 1 after its panic": {log: []string{panicked}, outcome: red(1)},
		"another panic":          {log: []string{"panic: runtime error: index out of range\n"}, outcome: red(2)},
		"the words in part":      {log: []string{"    main_test.go:1: panic: test timed out\n"}, outcome: red(2)},
		"green":                  {log: []string{panicked}, outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}},
		"a command's red":        {log: []string{panicked}, outcome: red(2), command: true},
	} {
		unit := job{own: time.Minute, panicked: &timeoutPanic{}}
		for _, piece := range test.log {
			unit.panicked.read([]byte(piece))
		}
		if test.command {
			unit = job{}
		}

		judged := unit.judged(execute.Result{Outcome: test.outcome})

		require.Equal(t, test.timedOut, judged.TimedOut, name)
		require.Equal(t, test.outcome.ExitCode, judged.ExitCode, name)
		require.Equal(t, test.outcome.Verdict, judged.Verdict, name)
	}
}
