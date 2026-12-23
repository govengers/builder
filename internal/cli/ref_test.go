package cli_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/follow"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/snapshot"
)

// lack makes the server end the next run for a commit it does not have.
func lack(harness *harness) {
	harness.api.firstReads = []cli.Run{lackingRun()}
	harness.follower.firstEnds = []follow.End{{State: "finished", Verdict: "errored"}}
}

// refCommit is a --ref's commit, another one than the snapshot of its tree.
const refCommit = "4444444444444444444444444444444444444444"

// lackingRun is how the server ends a run with ref whose commit it does not have (B69).
func lackingRun() cli.Run {
	return cli.Run{
		ID: runID, Project: "project", Recipe: "check", State: cli.RunStateFinished, Verdict: cli.VerdictErrored,
		Commit: refCommit, Summary: model.ErrCommitNotFound.Error(),
	}
}

func TestRunPushesTheRefTheServerLacks(t *testing.T) {
	harness := newHarness(t)
	lack(harness)
	harness.line = "a line" // the fallback's run carries none: it is not this worktree's work (B142)

	exit := harness.run("run", "check", "--fresh", "--ref", refCommit)

	require.Equal(t, cli.ExitGreen, exit, harness.stderr.String())
	require.Equal(t, []cli.RunRequest{
		{Project: "project", Recipe: "check", Ref: refCommit, Fresh: true},
		{Project: "project", Recipe: "check", Fresh: true},
	}, harness.api.requests)
	require.NotEqual(t, harness.api.requestIDs[0], harness.api.requestIDs[1], "another run, another request id")
	require.Equal(t, []string{refCommit}, harness.snapshotted)
	require.Zero(t, harness.snapshots, "the working tree plays no part")
	require.Len(t, harness.pushes, 1)
	require.Equal(t, commit, harness.pushedCommit)
	require.Contains(t, harness.stderr.String(), "run "+runID+": "+model.ErrCommitNotFound.Error()+"; 444444444444 is judged as a snapshot")
}

func TestRunSaysInJSONThatItPushesTheRef(t *testing.T) {
	harness := newHarness(t)
	lack(harness)

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--json", "--ref", refCommit))

	var names []string
	for _, event := range decodeEvents(t, harness.stdout.String()) {
		if name, _ := event["event"].(string); name != "log" && name != "following" {
			names = append(names, name)
		}
	}
	require.Equal(t, []string{"requested", "pushingRef", "snapshot", "requested", "pushed", "end"}, names)
}

func TestRunReportsAnErroredRefItCannotPush(t *testing.T) {
	testCases := []struct {
		name        string
		ended       func(run *cli.Run)
		commitError error
		wantStderr  string
	}{
		{name: "the repository lacks the commit too", commitError: snapshot.ErrNoCommit},
		{name: "its tree cannot be a snapshot", commitError: snapshot.ErrSubmodule, wantStderr: "cannot be pushed instead: " + snapshot.ErrSubmodule.Error()},
		{name: "git fails", commitError: errors.New("no space left"), wantStderr: "cannot be pushed instead: no space left"},
		{name: "the server has its tree", ended: func(run *cli.Run) { run.Tree = tree }},
		{name: "errored for another reason", ended: func(run *cli.Run) { run.Summary = "the sandbox was lost: gone" }},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			harness := newHarness(t)
			ended := lackingRun()
			if testCase.ended != nil {
				testCase.ended(&ended)
			}
			harness.api.run = ended
			harness.follower.end.Verdict = string(cli.VerdictErrored)
			harness.commitError = testCase.commitError

			exit := harness.run("run", "check", "--ref", refCommit)

			require.Equal(t, cli.ExitErrored, exit)
			require.Len(t, harness.api.requests, 1)
			require.Empty(t, harness.pushes)
			require.Contains(t, harness.stderr.String(), ended.Summary)
			require.Contains(t, harness.stderr.String(), testCase.wantStderr)
		})
	}
}

func TestRunKeepsOneEndInJSONWhenTheRefCannotBePushed(t *testing.T) {
	harness := newHarness(t)
	lack(harness)
	harness.commitError = snapshot.ErrSubmodule

	require.Equal(t, cli.ExitErrored, harness.run("run", "check", "--json", "--ref", refCommit))

	for _, event := range decodeEvents(t, harness.stdout.String()) {
		require.NotEqual(t, "error", event["event"], "the verdict stands: the CLI did not fail")
	}
	require.Contains(t, harness.stderr.String(), "cannot be pushed instead")
}

func TestRunReadsAnErroredRefRunAgain(t *testing.T) {
	harness := newHarness(t)
	lack(harness)
	harness.api.runErrors = 1

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--ref", refCommit), harness.stderr.String())
	require.Len(t, harness.pushes, 1)
}

// The end frame decides the outcome (B72), so a run that cannot be read stays errored.
func TestRunReportsTheEndFrameOfAnErroredRefRunItCannotRead(t *testing.T) {
	harness := newHarness(t)
	lack(harness)
	harness.api.runErrors = 2

	require.Equal(t, cli.ExitErrored, harness.run("run", "check", "--json", "--ref", refCommit))
	events := decodeEvents(t, harness.stdout.String())
	require.Equal(t, "end", events[len(events)-1]["event"])
	require.Contains(t, harness.stderr.String(), "could not be read, so nothing was pushed")
	require.Empty(t, harness.pushes)
}

func TestRunPushesNoCommitItDidNotAskFor(t *testing.T) {
	harness := newHarness(t)
	lack(harness)
	harness.api.firstReads[0].Commit = commit

	require.Equal(t, cli.ExitFailure, harness.run("run", "check", "--ref", refCommit))
	require.Contains(t, harness.stderr.String(), "nothing was pushed")
	require.Empty(t, harness.snapshotted)
	require.Len(t, harness.api.requests, 1)
}

func TestRunReportsTheTimeOfTheCommitsSnapshot(t *testing.T) {
	harness := newHarness(t)
	lack(harness)
	harness.commitTakes = 30 * time.Millisecond

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--json", "--ref", refCommit))

	for _, event := range decodeEvents(t, harness.stdout.String()) {
		if event["event"] == "snapshot" {
			require.GreaterOrEqual(t, event["durationMs"], float64(30))
		}
	}
}

func TestRunWithNoFollowPushesNothingForARef(t *testing.T) {
	harness := newHarness(t)
	lack(harness)

	require.Equal(t, cli.ExitGreen, harness.run("run", "check", "--no-follow", "--ref", refCommit))

	require.Len(t, harness.api.requests, 1)
	require.Empty(t, harness.snapshotted)
	require.Empty(t, harness.pushes)
	require.Contains(t, harness.stderr.String(), "builder log "+runID)
}
