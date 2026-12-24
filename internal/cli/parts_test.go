package cli_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/pkg/api"
)

// splitHarness has a split run with a part of one shard and one of two, the second shard red.
func splitHarness(t *testing.T) *harness {
	t.Helper()
	built := newHarness(t)
	built.api.run.Split = true
	built.api.run.Verdict, built.api.run.ExitCode, built.api.run.Summary = cli.VerdictRed, new(1), "1 of 3 parts red: unit 2/2"
	built.follower.end = follow.End{State: "finished", Verdict: "red", ExitCode: new(1)}
	part := func(id, name string, shard int, verdict cli.Verdict) cli.Run {
		run := cli.Run{
			ID: id, ParentRun: runID, Part: name, State: cli.RunStateFinished, Verdict: verdict,
			StageDurations: []cli.StageDuration{{Stage: "queue", Milliseconds: 1500}, {Stage: "command", Milliseconds: 64000}},
		}
		if shard > 0 {
			run.ShardIndex, run.ShardTotal = new(shard), new(2)
		}
		return run
	}
	lint := part("lint-run", "lint", 0, cli.VerdictGreen)
	lint.Replayed, lint.SourceRun, lint.StageDurations = true, sourceRunID, nil
	slow := part("unit-2-run", "unit", 2, cli.VerdictRed)
	slow.TimedOut = true
	built.api.parts = []cli.Run{lint, part("unit-1-run", "unit", 1, cli.VerdictGreen), slow}
	return built
}

func TestASplitRunsPartsFollowItsVerdictAsATable(t *testing.T) {
	harness := splitHarness(t)

	require.Equal(t, cli.ExitRed, harness.run("run", "check"))

	require.Contains(t, harness.stderr.String(), `  part    verdict    command  waited
  lint    green            -       -  from the record
  unit/1  green         1m4s    1.5s
  unit/2  timed out     1m4s    1.5s
`)
	require.Equal(t, []string{runID}, harness.api.partReads)
}

// A declared part that needs another and never ran has a line in the table, with what kept it: the
// first of its needs that is not green, else the run's summary (B168).
func TestTheTableNamesThePartsThatNeverRan(t *testing.T) {
	harness := splitHarness(t)
	harness.api.run.Declared = []api.RecipePart{
		{Name: "lint"},
		{Name: "build"},
		{Name: "unit"},
		{Name: "service", Needs: []string{"build", "lint"}},
		{Name: "report", Needs: []string{"build"}},
	}
	harness.api.parts[0].Verdict, harness.api.parts[0].TimedOut = cli.VerdictRed, true

	harness.run("run", "check")

	require.Contains(t, harness.stderr.String(), "  service  not run          -       -  lint is timed out\n")
	require.Contains(t, harness.stderr.String(), "  report   not run          -       -  see the summary\n")
}

func TestTheTableNamesTheAgentsWhereAgentsRanParts(t *testing.T) {
	harness := splitHarness(t)
	harness.api.parts[1].AgentID = "agent-a"

	harness.run("log", runID)

	require.Contains(t, harness.stderr.String(), "  part    verdict    command  waited  agent\n")
	require.Contains(t, harness.stderr.String(), "  unit/1  green         1m4s    1.5s  agent-a\n")
	require.Contains(t, harness.stderr.String(), "  lint    green            -       -  -        from the record\n")
}

func TestASplitRunsJSONHasAnEventPerPartBeforeItsEnd(t *testing.T) {
	harness := splitHarness(t)

	require.Equal(t, cli.ExitRed, harness.run("log", runID, "--json"))

	events := decodeEvents(t, harness.stdout.String())
	require.Equal(t, "end", events[len(events)-1]["event"])
	parts := events[len(events)-4 : len(events)-1]
	for _, event := range parts {
		require.Equal(t, "part", event["event"])
		require.Equal(t, runID, event["parentRun"])
	}
	require.Nil(t, parts[0]["commandMs"])
	require.Equal(t, sourceRunID, parts[0]["sourceRun"])
	require.InDelta(t, 2, parts[2]["shardIndex"], 0)
	require.InDelta(t, 64000, parts[2]["commandMs"], 0)
	require.InDelta(t, 1500, parts[2]["queueMs"], 0)
	require.Equal(t, true, parts[2]["timedOut"])
}

func TestPartsThatCannotBeReadLeaveTheVerdict(t *testing.T) {
	harness := splitHarness(t)
	harness.api.partsError = errors.New("the server could not be reached")

	require.Equal(t, cli.ExitRed, harness.run("run", "check", "--json"))
	require.Contains(t, harness.stderr.String(), "the parts of run "+runID+" could not be read: the server could not be reached")
}

func TestLogFollowsThePartItIsGiven(t *testing.T) {
	for name, expected := range map[string]string{"lint": "lint-run", "unit/2": "unit-2-run"} {
		harness := splitHarness(t)

		harness.run("log", runID, "--part", name)

		require.Equal(t, expected, harness.follower.followed, name)
	}
}

func TestLogRefusesAPartThatIsNotOne(t *testing.T) {
	for name, said := range map[string]string{
		"unit":   "runs in shards; name one of: unit/1, unit/2",
		"unit/3": "has no part unit/3; its parts are: lint, unit/1, unit/2",
		"test":   "has no part test;",
	} {
		harness := splitHarness(t)

		require.Equal(t, cli.ExitFailure, harness.run("log", runID, "--part", name), name)
		require.Contains(t, harness.stderr.String(), said, name)
		require.Empty(t, harness.follower.followed, name)
	}

	harness := newHarness(t)
	require.Equal(t, cli.ExitFailure, harness.run("log", runID, "--part", "lint"))
	require.Contains(t, harness.stderr.String(), "has no parts")
}

func TestAnEmptyPartIsRefused(t *testing.T) {
	harness := splitHarness(t)

	require.Equal(t, cli.ExitFailure, harness.run("log", runID, "--part="))

	require.Contains(t, harness.stderr.String(), "--part needs a part")
}

// A run that cannot be read after its end may be split all the same: its parts are asked for, and
// the verdict stands.
func TestAnUnreadRunStillShowsItsParts(t *testing.T) {
	harness := splitHarness(t)
	harness.api.runErrors = 100

	require.Equal(t, cli.ExitRed, harness.run("log", runID))

	require.Contains(t, harness.stderr.String(), "run "+runID+" could not be read")
	require.Contains(t, harness.stderr.String(), "unit/2")
}
