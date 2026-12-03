package model_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestTheTerminationDecidesTheVerdict(t *testing.T) {
	t.Parallel()
	cases := []struct {
		termination model.Termination
		expected    model.Outcome
		decided     bool
	}{
		{termination: model.Termination{Kind: model.TerminationExited}, expected: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}, decided: true},
		{termination: model.Termination{Kind: model.TerminationExited, ExitCode: 1}, expected: model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"}, decided: true},
		{termination: model.Termination{Kind: model.TerminationTimedOut, ExitCode: 143}, expected: model.Outcome{Verdict: model.VerdictRed, ExitCode: new(143), Summary: "timed out after 90 s"}, decided: true},
		{termination: model.Termination{Kind: model.TerminationTimedOut}, expected: model.Outcome{Verdict: model.VerdictRed, ExitCode: new(124), Summary: "timed out after 90 s"}, decided: true},
		{termination: model.Termination{Kind: model.TerminationOutOfMemory, ExitCode: 137}, expected: model.Errored("the sandbox was killed for memory"), decided: true},
		{termination: model.Termination{Kind: model.TerminationNotStarted, Detail: "no just"}, expected: model.Errored("the sandbox did not start: no just"), decided: true},
		{termination: model.Termination{Kind: model.TerminationLost, Detail: "gone"}, expected: model.Errored("the sandbox was lost: gone"), decided: true},
		{termination: model.Termination{Kind: model.TerminationCancelled}},
	}
	for _, testCase := range cases {
		outcome, decided := testCase.termination.Outcome(90 * time.Second)
		require.Equal(t, testCase.decided, decided, testCase.termination.Kind)
		require.Equal(t, testCase.expected, outcome, testCase.termination.Kind)
		if decided {
			_, err := model.Run{State: model.RunStateRunning}.Finished(outcome)
			require.NoError(t, err, "every decided outcome is one a run can finish with")
		}
	}
}

func TestARunCopiesItsExecutionAndRecordsItsLaunch(t *testing.T) {
	t.Parallel()
	recipe := model.Recipe{Name: "check", Command: []string{"just", "check"}, Timeout: time.Minute, Kind: model.RecipeKindCheck}
	execution := model.ExecutionOf(model.Project{Image: "sandbox:1"}, recipe)
	recipe.Command[0] = "changed"
	require.Equal(t, model.Execution{Command: []string{"just", "check"}, Timeout: time.Minute, Kind: model.RecipeKindCheck, Image: "sandbox:1"}, execution)

	running := model.Run{ID: uuid.New(), State: model.RunStateRunning}
	launched, err := running.Launched("sha256:abc", treeHash)
	require.NoError(t, err)
	require.Equal(t, "sha256:abc", launched.ImageDigest)
	require.Equal(t, treeHash, launched.Tree)
	_, err = running.Launched("", "not a tree")
	require.ErrorIs(t, err, model.ErrInvalid)
	withTree := running
	withTree.Tree = commitHash
	_, err = withTree.Launched("sha256:abc", treeHash)
	require.ErrorIs(t, err, model.ErrInvalid, "a pushed run's tree does not change")
	_, err = model.Run{State: model.RunStateCancelled}.Launched("sha256:abc", treeHash)
	require.ErrorIs(t, err, model.ErrConflict)
}

func TestOnlyAWaitingRunExpires(t *testing.T) {
	t.Parallel()
	expired, err := model.Run{State: model.RunStateWaiting}.Expired()
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, expired.State)
	require.Equal(t, model.SummaryNoPush, expired.Summary)
	require.Nil(t, expired.CancelledBy)
	_, err = model.Run{State: model.RunStateQueued}.Expired()
	require.ErrorIs(t, err, model.ErrConflict)
}
