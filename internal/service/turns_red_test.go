package service_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// endAs reports the assignment ended with the verdict.
func (a *slotAgent) endAs(assign protocol.Assign, verdict string, exitCode int) {
	a.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence})
	a.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digestOfTests,
		Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exitCode},
	})
}

// Once a part ended red, the waiting parts of its split run go behind the other waiting runs, also
// after a restart; a part that only errored or was cancelled changes nothing (B139).
func TestOnlyARedPartPutsItsSplitRunBehindTheOthers(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]struct {
		verdict   string // of the first split run's first part, empty for a cancel of it
		restarted bool
		behind    bool
	}{
		"red":                     {verdict: "red", behind: true},
		"red, read after restart": {verdict: "red", restarted: true, behind: true},
		"errored":                 {verdict: "errored"},
		"cancelled":               {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			options := testapplication.LeadingOptions{
				URL: maintained.Database(t), Installation: uuid.New(), Events: &testapplication.Events{},
				Execution: testapplication.ExecutionOptions{OnAgents: true},
			}
			application := testapplication.NewLeading(t, options)
			_, key := application.IssueAgentKey(t, "agent-1")
			agent := connectSlotAgent(t, application, key, 1)
			commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
			first := requestRef(t, application, commit)
			awaitWaiting(t, application, 2)
			second := requestFresh(t, application, commit)
			awaitWaiting(t, application, 4)
			agent.free(1)
			assign, split, _ := agent.take(t)
			require.Equal(t, first, split)
			switch {
			case table.verdict == "":
				_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: assign.Assignment}, nil)
				require.NoError(t, err)
				awaitWaiting(t, application, 3)
				agent.free(1)
			case table.restarted:
				agent.free(0)
				agent.endAs(assign, table.verdict, 1)
				awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
				application.Stop()
				application = testapplication.NewLeading(t, options)
				awaitWaiting(t, application, 3)
				agent = connectSlotAgent(t, application, key, 1)
				agent.free(1)
			default:
				agent.free(0) // no slot before the verdict is written
				agent.endAs(assign, table.verdict, 1)
				awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
				// the record says finished a moment before the queue hears of a red end: it has
				// once the report is no longer on its way to its verdict
				require.Eventually(t, func() bool { return !application.Execution.Dispatcher.VerdictPending(assign.Assignment) },
					testapplication.AwaitDeadline, 5*time.Millisecond, "the report was never done with")
				agent.free(1)
			}
			_, split, _ = agent.take(t)

			want := first
			if table.behind {
				want = second
			}
			require.Equal(t, want, split)
		})
	}
}
