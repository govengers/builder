package cli_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/pkg/api"
)

func TestLogFollowsOneUnitsLog(t *testing.T) {
	t.Parallel()
	harness := newHarness(t)
	harness.follower.log, harness.follower.end = "--- FAIL: TestA\n", follow.End{State: "finished", Verdict: "red", Offset: 16}

	require.Equal(t, cli.ExitRed, harness.run("log", runID, "--unit", "internal/a", "--attempt", "2"))
	require.Equal(t, follow.Unit{Name: "internal/a", Attempt: 2}, harness.unit)
	require.Contains(t, harness.stdout.String(), "--- FAIL: TestA")
	require.Contains(t, harness.stderr.String(), "unit internal/a of run "+runID+": red")

	require.Equal(t, cli.ExitRed, harness.run("log", runID, "--unit", "internal/a", "--json"))
	require.Contains(t, harness.stdout.String(), `"event":"unitEnd"`)
	for _, arguments := range [][]string{{"--attempt", "1"}, {"--unit="}, {"--unit", "a", "--attempt", "0"}} {
		require.Equal(t, cli.ExitFailure, harness.run(append([]string{"log", runID}, arguments...)...), arguments)
	}
}

func TestAUnitsRunsEndNamesItsFirstFailure(t *testing.T) {
	t.Parallel()
	harness := newHarness(t)
	harness.api.run.FirstFailure = &api.FirstFailure{Unit: "example.com/m/a", Attempt: 1, Tests: []string{"TestA", "TestB"}}

	harness.run("log", runID)
	require.Contains(t, harness.stderr.String(), "first failure: example.com/m/a (TestA, TestB); its log: builder log "+runID+" --unit example.com/m/a")

	harness.run("log", runID, "--json")
	require.Contains(t, harness.stdout.String(), `"firstFailure":{"unit":"example.com/m/a"`)
}

func TestTheFirstFailureIsSaidOnceWhileTheLogIsFollowed(t *testing.T) {
	t.Parallel()
	failure := &api.FirstFailure{Unit: "example.com/m/a", Attempt: 1, Tests: []string{"TestA"}}
	line := "first failure: example.com/m/a (TestA); its log: builder log " + runID + " --unit example.com/m/a"
	for name, arguments := range map[string][]string{"human": {"log", runID}, "json": {"log", runID, "--json"}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			harness := newHarness(t)
			told := make(chan struct{})
			harness.api.run.FirstFailure, harness.api.failure, harness.api.toldFailure, harness.follower.until = failure, failure, told, func() { <-told }

			harness.run(arguments...)

			if name == "json" {
				require.Equal(t, 1, strings.Count(harness.stdout.String(), `"event":"firstFailure"`), harness.stdout.String())
				require.Contains(t, harness.stdout.String(), `"tests":["TestA"]`)
				return
			}
			require.Equal(t, 1, strings.Count(harness.stderr.String(), line), harness.stderr.String())
			require.Less(t, strings.Index(harness.stderr.String(), line), strings.Index(harness.stderr.String(), "green"), "before the summary")
		})
	}
}

func TestABuildThatTimedOutExitsAsTimedOut(t *testing.T) {
	t.Parallel()
	harness := newHarness(t)
	harness.follower.log, harness.follower.end = "slow\n", follow.End{Kind: "build", State: "finished", Verdict: "red", TimedOut: true, Offset: 5}

	require.Equal(t, cli.ExitTimedOut, harness.run("log", runID, "--build"))
	require.Contains(t, harness.stderr.String(), "build of run "+runID+": timed out")

	require.Equal(t, cli.ExitTimedOut, harness.run("log", runID, "--build", "--json"))
	require.Contains(t, harness.stdout.String(), `"event":"buildEnd"`)
	require.NotContains(t, harness.stdout.String(), `"unit"`)
}

// A log that ends before the run's change with its first failure arrives still says it, before
// the end (B124).
func TestAFirstFailureMissedWhileFollowingIsSaidBeforeTheEnd(t *testing.T) {
	t.Parallel()
	harness := newHarness(t)
	harness.api.run.FirstFailure = &api.FirstFailure{Unit: "example.com/a", Attempt: 1, Tests: []string{"TestA"}}
	harness.api.run.Verdict, harness.follower.end.Verdict = cli.VerdictRed, "red"

	require.Equal(t, cli.ExitRed, harness.run("log", runID, "--json"))

	output := harness.stdout.String()
	require.Equal(t, 1, strings.Count(output, `"event":"firstFailure"`), output)
	require.Less(t, strings.Index(output, `"event":"firstFailure"`), strings.Index(output, `"event":"end"`), output)
}
