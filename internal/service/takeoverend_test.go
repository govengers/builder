package service_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// The same for a reader that followed the running command (B163).
func TestALiveReaderOfAWholeLogEndsWithTheVerdict(t *testing.T) {
	application := standbyApplication(t, nil)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	id := assign.Assignment
	reader, err := application.Execution.LogService.Follow(t.Context(), id)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	agent.SendLog(protocol.LogBytes{Assignment: id, Fence: assign.Fence, Data: []byte("abcd")})
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: id, Fence: assign.Fence, LogBytes: 4, Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)}})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.NoError(t, agent.Connection.Close())
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, done, err := reader.Wait(ctx, 4)
	require.NoError(t, err)
	require.True(t, done)
}

// An agent's logEnd that names less than its verdict ends the reader that waits and the next one
// alike (B163).
func TestALogEndShortOfTheVerdictEndsEveryReader(t *testing.T) {
	application := standbyApplication(t, nil)
	assign, key := loggedRun(t, application, "abcdefgh")
	id := assign.Assignment
	require.NoError(t, os.Truncate(application.Execution.Logs.Path(id), 4))
	reader, err := application.Execution.LogService.Follow(t.Context(), id)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{holding(assign, 8)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	var resend protocol.Resend
	again.Read(protocol.TypeResend, &resend)
	again.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: id, Fence: assign.Fence, Bytes: 4})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, done, err := reader.Wait(ctx, 4)
	require.NoError(t, err)
	require.True(t, done)
	next, err := application.Execution.LogService.Follow(t.Context(), id)
	require.NoError(t, err)
	defer func() { require.NoError(t, next.Close()) }()
	_, done, err = next.Wait(ctx, 4)
	require.NoError(t, err)
	require.True(t, done)
}

// A run given up with its agent gets what another server has of its log (B163).
func TestTheLogOfARunLostHereIsAskedOfTheOtherServers(t *testing.T) {
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true, LogSource: longestCopy("saved prefix")})
	_, key := application.IssueAgentKey(t, "agent-1")
	_, assign := assigned(t, application, key, testapplication.NewHello())
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(testapplication.NewHello())
	awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State.Ended() })
	require.Contains(t, readLog(t, application, assign.Assignment), "saved prefix")
}

// So does a reader that followed it while it ran: the claim is made before that reader is
// completed (B163).
func TestALiveReaderOfALostRunGetsWhatAnotherServerHas(t *testing.T) {
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true, LogSource: longestCopy("saved prefix")})
	_, key := application.IssueAgentKey(t, "agent-1")
	_, assign := assigned(t, application, key, testapplication.NewHello())
	reader, err := application.Execution.LogService.Follow(t.Context(), assign.Assignment)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(testapplication.NewHello())
	awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State.Ended() })
	require.Contains(t, readFrom(t, reader, 0), "saved prefix")
}

// A logEnd that came before the cancellation is remembered (B163).
func TestACancelledRunWithItsLogEndIsNotWaitedFor(t *testing.T) {
	application := standbyApplication(t, nil)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	id := assign.Assignment
	agent.SendLog(protocol.LogBytes{Assignment: id, Fence: assign.Fence, Data: []byte("abcd")})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: id, Fence: assign.Fence, Bytes: 4})
	require.Eventually(t, func() bool {
		look, err := application.Execution.Logs.Look(id, 1, uuid.Nil)
		return err == nil && look.Size == 4
	}, time.Second, 10*time.Millisecond)
	_, err := application.Runs.Cancel(asAdmin(t, application), id)
	require.NoError(t, err)
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.Eventually(t, func() bool {
		look, err := application.Execution.Logs.Look(id, 1, uuid.Nil)
		return err == nil && !look.Claimed
	}, time.Second, 10*time.Millisecond)
	reader, err := application.Execution.LogService.Follow(t.Context(), id)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	_, done, err := reader.Wait(ctx, 4)
	require.NoError(t, err)
	require.True(t, done)
}

// The merge of a split run asks the other servers for the log of a part whose agent is lost, and
// does not wait for more (B163).
func TestASplitRunTakesTheLostPartsLogFromAnotherServer(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, OnAgents: true, AgentStandbys: true, LogSource: longestCopy("saved prefix")})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	key, _ := application.IssueAgentKey(t, "agent-1")
	taken, err := application.Runs.Assign(t.Context(), parts[0].ID, service.AgentTake{
		Agent: key, Session: uuid.New(), Taken: time.Now(), Digest: func(uuid.UUID, string) string { return "" },
	})
	require.NoError(t, err)
	_, err = application.Runs.GiveUpOnAgent(t.Context(), taken.ID, model.GiveUp{Agent: key, Fence: taken.Fence(), Summary: model.SummaryLostAgent})
	require.NoError(t, err)
	finishPart(t, application, parts[1], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	merger, err := service.NewPartsService(&service.PartsServiceOptions{
		RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events,
		Mender: application.Execution.Mender, LogOwed: application.Execution.Dispatcher.OwesLog,
	})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	require.NoError(t, merger.Settle(ctx, id))

	merged, err := application.Runs.ByID(t.Context(), id)
	require.NoError(t, err)
	require.True(t, merged.State.Ended())
	require.Contains(t, logOf(t, application, id), "saved prefix")
}
