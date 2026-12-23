package service_test

import (
	"context"
	"testing"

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
				URL: postgres.Database(t), Installation: uuid.New(), Events: &testapplication.Events{},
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
				// the agent's slot is free right after its report, whatever the server has written
				agent.endAs(assign, table.verdict, 1)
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

// The report of a red part counts only while the record agrees: cancelled while its verdict waits
// for its log, or reported for another assignment and then errored, the part's sibling keeps its
// turn (B139).
func TestAReportTheRecordDoesNotKeepAsRedChangesNoTurn(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]func(t *testing.T, application *testapplication.Application, agent *slotAgent, assign protocol.Assign){
		"cancelled while the verdict waits for its log": func(t *testing.T, application *testapplication.Application, agent *slotAgent, assign protocol.Assign) {
			agent.Send(protocol.Finished{
				Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digestOfTests, LogBytes: 10,
				Outcome: protocol.Outcome{Verdict: "red", ExitCode: new(1)},
			})
			var resend protocol.Resend
			agent.Read(protocol.TypeResend, &resend) // the report is taken
			_, err := application.Client(t, testapplication.AdminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: assign.Assignment}, nil)
			require.NoError(t, err)
			var settled protocol.Settled
			agent.Read(protocol.TypeSettled, &settled)
			agent.free(1)
		},
		"reported with another fence, then errored": func(t *testing.T, _ *testapplication.Application, agent *slotAgent, assign protocol.Assign) {
			other := assign
			other.Fence++
			agent.endAs(other, "red", 1)
			agent.endAs(assign, "errored", 1)
			agent.free(1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := onAgents(t)
			_, key := application.IssueAgentKey(t, "agent-1")
			agent := connectSlotAgent(t, application, key, 1)
			commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
			first := requestRef(t, application, commit)
			awaitWaiting(t, application, 2)
			requestFresh(t, application, commit)
			awaitWaiting(t, application, 4)
			agent.free(1)
			assign, split, _ := agent.take(t)
			require.Equal(t, first, split)

			end(t, application, agent, assign)
			_, split, _ = agent.take(t)

			require.Equal(t, first, split)
		})
	}
}

// Another agent's report of the part, which the record refuses, leaves the owner's red report as
// it is (B139).
func TestAnotherAgentsReportLeavesTheOwnersRedReport(t *testing.T) {
	t.Parallel()
	application := onAgents(t)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := connectSlotAgent(t, application, key, 1)
	_, otherKey := application.IssueAgentKey(t, "agent-2")
	other := connectSlotAgent(t, application, otherKey, 0)
	commit := closingProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "unit"})
	requestRef(t, application, commit)
	awaitWaiting(t, application, 2)
	second := requestFresh(t, application, commit)
	awaitWaiting(t, application, 4)
	agent.free(1)
	assign, _, _ := agent.take(t)
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Digest: digestOfTests, LogBytes: 10,
		Outcome: protocol.Outcome{Verdict: "red", ExitCode: new(1)},
	})
	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend) // the report is taken
	other.endAs(assign, "errored", 1)
	waiting, cancel := context.WithTimeout(t.Context(), testapplication.AwaitDeadline)
	defer cancel()
	_, refused := application.Events.Next(waiting, map[string]string{"name": "run.agent_finish", "run.id": assign.Assignment.String()})
	require.True(t, refused, "the other agent's report was never refused")

	agent.free(1)
	_, split, _ := agent.take(t)

	require.Equal(t, second, split)
}
