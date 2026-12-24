package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

const unarrived = "[builder] the agent did not finish this run: the end of its log may be missing\n"

// boundOfACopy takes the bound a claimed log's copy armed: all that remains until its deadline.
func boundOfACopy(t *testing.T, armed chan armedTimer) armedTimer {
	t.Helper()
	return awaitTimer(t, armed, func(delay time.Duration) bool { return delay > 0 && delay <= time.Minute })
}

// loggedRun is a finished run whose agent sent its whole log, written, and whose copy closed.
func loggedRun(t *testing.T, application *testapplication.Application, written string) (protocol.Assign, string) {
	t.Helper()
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	length := int64(len(written))
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte(written)})
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: length, Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)},
	})
	awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State == model.RunStateFinished })
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: length})
	require.Equal(t, written, readLog(t, application, assign.Assignment))
	return assign, key
}

func standbyApplication(t *testing.T, afterFunc func(time.Duration, func()) func() bool) *testapplication.Application {
	t.Helper()
	return testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true, AgentAfterFunc: afterFunc})
}

// holding is a hello's decided pair with a log of length bytes.
func holding(assign protocol.Assign, length int) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(
		`{"assignment":%q,"fence":%d,"digest":"","logBytes":%d,"stages":{},"outcome":{"verdict":"green","exitCode":0}}`,
		assign.Assignment, assign.Fence, length))
}

// The verdict is recorded and the leader's machine has only the beginning of the log: a reader
// whose wait is over gets it, the line that says what is missing, and nothing is written into the
// file. The agent that comes back later is asked for the rest, is told `settled` only once it is
// here, and the next reader sees the original (B163).
func TestAShortLogSaysWhatIsMissingUntilItsAgentBringsIt(t *testing.T) {
	t.Parallel()
	afterFunc, armed := deadlines()
	application := standbyApplication(t, afterFunc)
	written := strings.Repeat("0123456789\n", 13) + "01"
	assign, key := loggedRun(t, application, written)
	path := application.Execution.Logs.Path(assign.Assignment)
	require.NoError(t, os.Truncate(path, 100))
	for len(armed) > 0 {
		<-armed
	}
	reader, err := application.Execution.LogService.Follow(t.Context(), assign.Assignment)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	boundOfACopy(t, armed).work()
	read := readFrom(t, reader, 0)

	require.Equal(t, written[:100]+"\n[builder] 45 bytes of this log are missing here\n", read)
	require.Equal(t, written[:100], fileOf(t, path))

	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{holding(assign, len(written))}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	var resend protocol.Resend
	again.Read(protocol.TypeResend, &resend)
	require.Equal(t, int64(100), resend.Offset)
	again.Send(protocol.Finished{ // as the agent repeats it behind each welcome
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: int64(len(written)), Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)},
	})
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 100, Data: []byte(written[100:120])})
	_, err = again.Next(500 * time.Millisecond)
	require.Error(t, err, "no settled while 25 bytes are missing")
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 120, Data: []byte(written[120:])})
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)

	require.Equal(t, written, fileOf(t, path), "no settled before the last byte")
	require.Equal(t, written, readLog(t, application, assign.Assignment))
}

func fileOf(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path) //nolint:gosec // G304: the test's own log
	require.NoError(t, err)
	return string(data)
}

// A reader whose wait still runs gets the whole log from the agent that comes back, and no line
// (B163).
func TestAReaderWaitsForTheAgentToBringTheRest(t *testing.T) {
	t.Parallel()
	application := standbyApplication(t, nil)
	assign, key := loggedRun(t, application, "one\ntwo\n")
	require.NoError(t, os.Truncate(application.Execution.Logs.Path(assign.Assignment), 4))
	read := make(chan string, 1)
	reader, err := application.Execution.LogService.Follow(t.Context(), assign.Assignment)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	go func() { read <- readFrom(t, reader, 0) }()

	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{holding(assign, 8)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 4, Data: []byte("two\n")})

	select {
	case got := <-read:
		require.Equal(t, "one\ntwo\n", got)
	case <-time.After(10 * time.Second):
		t.Fatal("the reader waits although the log is whole")
	}
}

// A run given up with its agent has no agreed length: its reader is told that the end did not
// arrive (B163).
func TestALostRunsLogSaysItsEndDidNotArrive(t *testing.T) {
	t.Parallel()
	application := standbyApplication(t, nil)
	_, key := application.IssueAgentKey(t, "agent-1")
	_, assign := assigned(t, application, key, testapplication.NewHello())
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(testapplication.NewHello())
	awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State.Ended() })

	require.Equal(t, "\n"+unarrived, readLog(t, application, assign.Assignment))
}

// longestCopy is another server's copy of a log, which answers what it has of the range asked.
type longestCopy string

func (c longestCopy) LogBytes(ctx context.Context, _ uuid.UUID, _, from, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if from >= int64(len(c)) {
		return nil, nil
	}
	return []byte(c[from:min(from+length, int64(len(c)))]), nil
}

// The log of an ended run that is gone here is taken from the server that has it (B163).
func TestAnEndedRunsLostLogIsTakenFromAnotherServer(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, AgentStandbys: true, LogSource: longestCopy("done"),
	})
	assign, _ := loggedRun(t, application, "done")
	require.NoError(t, os.Remove(application.Execution.Logs.Path(assign.Assignment)))

	require.Equal(t, "done", readLog(t, application, assign.Assignment))
}

// standbyRuled is newRuled on a server with standbys, whose other servers answer source.
func standbyRuled(t *testing.T, source service.LogSource) ruled {
	t.Helper()
	setup := startedUnitsRun(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{
		OnAgents: true, AgentStandbys: true, AgentUnits: &planOf{units: 1}, UnitLogsLeft: true, LogSource: source,
	}))
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: setup.application.Pool, Auditor: setup.application.Audit})
	require.NoError(t, err)
	return ruled{unwritten: setup, runs: runs}
}

// shortPart is a split run whose first part ended red with four of the eight bytes of its log
// here.
func shortPart(t *testing.T, application *testapplication.Application) (uuid.UUID, uuid.UUID, *service.PartsService) {
	t.Helper()
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	split, parts := queuedSplit(t, application, commit)
	log, err := application.Execution.Logs.Create(parts[0].ID)
	require.NoError(t, err)
	_, err = log.Write([]byte("one\n"))
	require.NoError(t, err)
	require.NoError(t, log.Close())
	_, err = application.Runs.Start(t.Context(), parts[0].ID, model.Start{
		ImageDigest: testapplication.DigestOf(parts[0].Image), Tree: parts[0].Tree, WorkspaceCommit: parts[0].Commit, ExecutionPolicy: application.Execution.Policy,
	}, model.Stages{})
	require.NoError(t, err)
	_, err = application.Runs.Finish(t.Context(), parts[0].ID, model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1)}, model.Stages{LogBytes: new(int64(8))})
	require.NoError(t, err)
	mender, err := service.NewLogMender(application.Execution.Logs, nil)
	require.NoError(t, err)
	merger, err := service.NewPartsService(&service.PartsServiceOptions{
		RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events, Mender: mender,
	})
	require.NoError(t, err)
	return split, parts[0].ID, merger
}

// A part's log that is lost says so in its block of the split run's log (B163).
func TestAShortPartsBlockSaysWhatIsMissing(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	split, _, merger := shortPart(t, application)

	require.NoError(t, merger.Settle(t.Context(), split))

	require.Contains(t, logOf(t, application, split), "one\n")
	require.Contains(t, logOf(t, application, split), "[builder] 4 bytes of this part's log are missing here\n")
}

// The merge waits for the rest of a part's short log, and takes it as soon as it is here (B163).
func TestAMergeWaitsForTheRestOfAPartsLog(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	split, part, merger := shortPart(t, application)
	rest, err := application.Execution.Logs.Copy(part, 1)
	require.NoError(t, err)
	merged := make(chan error, 1)
	go func() { merged <- merger.Settle(t.Context(), split) }()
	select {
	case err := <-merged:
		t.Fatalf("merged without the rest: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	_, err = rest.Append(4, []byte("two\n"))
	require.NoError(t, err)
	require.NoError(t, rest.Close())

	select {
	case err := <-merged:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the merge waits although the log is whole")
	}
	require.Contains(t, logOf(t, application, split), "one\ntwo\n")
	require.NotContains(t, logOf(t, application, split), "missing here")
}

func newUnitLogsWith(t *testing.T, application *testapplication.Application, mender *service.LogMender) *service.UnitLogService {
	t.Helper()
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	written, err := service.NewUnitLogService(&service.UnitLogServiceOptions{
		RunRepository: runs, RunUnitRepository: units, Logs: application.Execution.Logs, Emitter: application.Events, Mender: mender,
	})
	require.NoError(t, err)
	return written
}

// A run given up with its agent keeps its line also after the agent brought the rest, and gets no
// length in the record (B163).
func TestALostRunKeepsItsLineAfterALateTail(t *testing.T) {
	t.Parallel()
	application := standbyApplication(t, nil)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("ab")})
	require.Eventually(t, func() bool {
		data, err := os.ReadFile(application.Execution.Logs.Path(assign.Assignment))
		return err == nil && string(data) == "ab"
	}, 5*time.Second, 10*time.Millisecond)
	application.DialAgent(t, testapplication.AgentDial{Key: key}).Hello(testapplication.NewHello())
	awaitRun(t, application, assign.Assignment, func(run model.Run) bool { return run.State.Ended() })

	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{holding(assign, 4)}
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	var resend protocol.Resend
	again.Read(protocol.TypeResend, &resend)
	again.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Offset: 2, Data: []byte("cd")})
	again.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 4})

	require.Eventually(t, func() bool {
		look, err := application.Execution.Logs.Look(assign.Assignment, 1, uuid.Nil)
		return err == nil && !look.Claimed && look.Size == 4
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, "abcd\n[builder] the agent did not finish this run: the end of its log may be missing\n", readLog(t, application, assign.Assignment))
	run, err := application.Runs.ByID(t.Context(), assign.Assignment)
	require.NoError(t, err)
	require.Nil(t, run.Stages.LogBytes)
}

// A log that is whole ends its claim: a reader has its end although the agent keeps the copy open.
func TestAWholeLogIsNotWaitedFor(t *testing.T) {
	t.Parallel()
	application := standbyApplication(t, nil)
	_, key := application.IssueAgentKey(t, "agent-1")
	agent, assign := assigned(t, application, key, testapplication.NewHello())
	id := assign.Assignment
	agent.SendLog(protocol.LogBytes{Assignment: id, Fence: assign.Fence, Data: []byte("abcd")})
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: id, Fence: assign.Fence, LogBytes: 4, Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)}})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	require.NoError(t, agent.Connection.Close())
	reader, err := application.Execution.LogService.Follow(t.Context(), id)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	_, done, err := reader.Wait(ctx, 4)
	require.NoError(t, err)
	require.True(t, done)
}

// A split run's parts are read with their assignment, which says that a part's log is lost and
// under which fence (B163).
func TestAPartIsReadWithItsAssignment(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, AgentStandbys: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	key, _ := application.IssueAgentKey(t, "agent-1")
	taken, err := application.Runs.Assign(t.Context(), parts[0].ID, service.AgentTake{Agent: key, Session: uuid.New(), Taken: time.Now(), Digest: func(uuid.UUID, string) string { return "" }})
	require.NoError(t, err)
	_, err = application.Runs.GiveUpOnAgent(t.Context(), taken.ID, model.GiveUp{Agent: key, Fence: taken.Fence(), Summary: model.SummaryLostAgent})
	require.NoError(t, err)
	read, err := application.Runs.Parts(t.Context(), id)
	require.NoError(t, err)
	require.NotNil(t, read[0].Assignment)
}

// An agent's logEnd short of the recorded length ends the waiting for good: no later reader waits,
// whether one had the log claimed before the logEnd came or none did.
func TestAShortLogEndEndsTheClaimForTheNextReaderToo(t *testing.T) {
	t.Parallel()
	for name, readFirst := range map[string]bool{"a reader waited": true, "nobody read yet": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			application := standbyApplication(t, nil)
			assign, key := loggedRun(t, application, "abcdefgh")
			id := assign.Assignment
			require.NoError(t, os.Truncate(application.Execution.Logs.Path(id), 4))
			ends := func() {
				t.Helper()
				reader, err := application.Execution.LogService.Follow(t.Context(), id)
				require.NoError(t, err)
				defer func() { require.NoError(t, reader.Close()) }()
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
				defer cancel()
				_, done, err := reader.Wait(ctx, 4)
				require.NoError(t, err)
				require.True(t, done)
			}
			var waiting *service.LogReader
			if readFirst {
				var err error
				waiting, err = application.Execution.LogService.Follow(t.Context(), id)
				require.NoError(t, err)
				defer func() { require.NoError(t, waiting.Close()) }()
			}
			hello := testapplication.NewHello()
			hello.Holding = []json.RawMessage{holding(assign, 8)}
			again := application.DialAgent(t, testapplication.AgentDial{Key: key})
			again.Hello(hello)
			var resend protocol.Resend
			again.Read(protocol.TypeResend, &resend)
			again.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: id, Fence: assign.Fence, Bytes: 4})
			require.Eventually(t, func() bool { // the logEnd is taken: the copy closed
				look, err := application.Execution.Logs.Look(id, 1, uuid.Nil)
				return err == nil && !look.Claimed
			}, testapplication.AwaitDeadline, 10*time.Millisecond)

			ends()
		})
	}
}

// A run lost under this leader has its log asked of the other servers.
func TestALostRunsLogIsAskedOfTheOtherServers(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true, LogSource: longestCopy("saved prefix")})
	_, key := application.IssueAgentKey(t, "agent-1")
	_, assign := assigned(t, application, key, testapplication.NewHello())
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(testapplication.NewHello())
	awaitRun(t, application, assign.Assignment, func(r model.Run) bool { return r.State.Ended() })
	got := readLog(t, application, assign.Assignment)
	require.Contains(t, got, "saved prefix")
}
