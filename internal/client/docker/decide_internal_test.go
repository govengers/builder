package docker

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// The one precedence of a run's verdict (B63), one case per adjacent pair: both pieces of
// evidence at once, and the earlier kind wins.
func TestTheVerdictHasOnePrecedence(t *testing.T) {
	t.Parallel()
	deadline := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	exited := containerState{Status: exitedStatus, ExitCode: 137, StartedAt: "2026-12-03T11:59:00Z"}
	late := exited
	late.FinishedAt = "2026-12-03T12:00:01Z"
	early := exited
	early.FinishedAt = "2026-12-03T11:59:59Z"
	created := containerState{Status: "created", StartedAt: neverStarted}
	running := containerState{Status: "running", Running: true, StartedAt: "2026-12-03T11:59:00Z"}
	cases := map[string]struct {
		evidence evidence
		expected model.Termination
	}{
		"cancelled before a kill for memory": {
			evidence: evidence{cancelled: true, sawOOM: true, state: running, stateRead: true},
			expected: model.Termination{Kind: model.TerminationCancelled},
		},
		"a kill for memory before a container that did not start": {
			evidence: evidence{state: containerState{Status: "created", StartedAt: neverStarted, OOMKilled: true}, stateRead: true},
			expected: model.Termination{Kind: model.TerminationOutOfMemory},
		},
		"a container that did not start before timed out": {
			evidence: evidence{state: created, stateRead: true, stopped: true},
			expected: model.Termination{Kind: model.TerminationNotStarted, Detail: "the container never ran"},
		},
		"timed out before the exit": {
			evidence: evidence{state: late, stateRead: true, deadline: deadline},
			expected: model.Termination{Kind: model.TerminationTimedOut, ExitCode: 137},
		},
		"the exit before lost": {
			evidence: evidence{state: early, stateRead: true, deadline: deadline, removed: true},
			expected: model.Termination{Kind: model.TerminationExited, ExitCode: 137},
		},
		// and what decides inside a kind
		"a kill for memory the stream showed, the deadline's stop cut by the bound": {
			evidence: evidence{sawOOM: true, stopped: true, unanswered: true, state: running},
			expected: model.Termination{Kind: model.TerminationOutOfMemory},
		},
		"an exit before the deadline, though the deadline's stop came": {
			evidence: evidence{state: early, stateRead: true, deadline: deadline, stopped: true},
			expected: model.Termination{Kind: model.TerminationExited, ExitCode: 137},
		},
		"the deadline's stop cut by the bound": {
			evidence: evidence{state: running, stopped: true, unanswered: true},
			expected: model.Termination{Kind: model.TerminationTimedOut},
		},
		"a runtime that stopped answering": {
			evidence: evidence{state: running, unanswered: true},
			expected: model.Termination{Kind: model.TerminationLost, Detail: "the runtime stopped answering"},
		},
		"still running": {
			evidence: evidence{state: running, stateRead: true},
			expected: model.Termination{Kind: model.TerminationLost, Detail: "the runtime stopped reporting the running container"},
		},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			termination, err := decide(testCase.evidence)
			require.NoError(t, err)
			require.Equal(t, testCase.expected, termination)
		})
	}

	failure := errors.New("the daemon answered 500")
	_, err := decide(evidence{state: running, failure: failure})
	require.ErrorIs(t, err, failure, "a failed read with no kind its evidence allows is the runtime's failure")
	termination, err := decide(evidence{sawOOM: true, failure: failure})
	require.NoError(t, err)
	require.Equal(t, model.TerminationOutOfMemory, termination.Kind, "a kill for memory comes before the failure")
}
