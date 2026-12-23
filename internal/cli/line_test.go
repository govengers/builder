package cli_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cli"
	"github.com/govengers/builder/internal/push"
)

var errNeverSent = fmt.Errorf("%w: authentication failed", push.ErrNotSent)

// A run of the working tree names its line; one with --ref or --no-supersede names none. Where
// git does not tell the line, the CLI says why and sends none.
func TestTheLineARunIsRequestedWith(t *testing.T) {
	for name, test := range map[string]struct {
		arguments []string
		failure   error
		line      string
	}{
		"the working tree":  {arguments: []string{"run", "check"}, line: "a line"},
		"--no-supersede":    {arguments: []string{"run", "check", "--no-supersede"}},
		"a ref":             {arguments: []string{"run", "check", "--ref", commit}},
		"an unreadable one": {arguments: []string{"run", "check"}, failure: errors.New("read-only git directory")},
	} {
		t.Run(name, func(t *testing.T) {
			harness := newHarness(t)
			harness.line, harness.lineError = "a line", test.failure

			require.Equal(t, cli.ExitGreen, harness.run(test.arguments...), harness.stderr.String())

			require.Equal(t, test.line, harness.api.requests[0].Line)
			if test.failure != nil {
				require.Contains(t, harness.stderr.String(), "replaces no earlier one: read-only git directory")
			}
		})
	}
}

// A run cancelled under its push, as a newer run of its line does, ends the command with the
// cancelled code and the run's summary, and is not cancelled again.
func TestARunReplacedWhileItIsPushedExitsCancelled(t *testing.T) {
	for name, failure := range map[string]error{"refused by the server": errors.New("push refused"), "never sent": errNeverSent} {
		t.Run(name, func(t *testing.T) {
			harness := newHarness(t)
			harness.pushError = failure
			harness.api.run.State, harness.api.run.Summary = cli.RunStateCancelled, "superseded by run 2"

			require.Equal(t, cli.ExitCancelled, harness.run("run", "check"))

			require.Contains(t, harness.stderr.String()+harness.stdout.String(), "superseded by run 2")
			require.Empty(t, harness.api.cancels)
			require.False(t, harness.follower.called)
		})
	}
}

// Without a follow, a push whose run a newer one replaced while the server took it is reported
// as replaced; a run of a ref pushes nothing that was taken, so it is not read.
func TestARunReplacedUnderItsPushIsReportedWithoutFollow(t *testing.T) {
	harness := newHarness(t)
	harness.api.run.State, harness.api.run.Summary = cli.RunStateCancelled, "superseded by run 2"

	require.Equal(t, cli.ExitCancelled, harness.run("run", "check", "--no-follow"))

	require.Contains(t, harness.stderr.String()+harness.stdout.String(), "superseded by run 2")
	require.Empty(t, harness.api.cancels)
}

// Without a follow, a run that cannot be read after its push is not said to go on.
func TestARunThatCannotBeReadAfterItsPushIsOfUnknownState(t *testing.T) {
	harness := newHarness(t)
	harness.api.runErrors = 100

	require.Equal(t, cli.ExitFailure, harness.run("run", "check", "--no-follow"))

	require.Contains(t, harness.stderr.String(), "run "+runID+" was pushed, but its state is unknown")
	require.Empty(t, harness.api.cancels)
}
