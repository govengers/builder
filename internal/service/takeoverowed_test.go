package service_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

func servedBy(t *testing.T, application *testapplication.Application, mender *service.LogMender) *service.LogService {
	t.Helper()
	served, err := service.NewLogService(&service.LogServiceOptions{
		RunService: application.Runs, Logs: application.Execution.Logs, Registerer: prometheus.NewRegistry(), Mender: mender,
	})
	require.NoError(t, err)
	return served
}

// The run's log written anew has what the writer wrote first: the build's steps line with it.
func TestARunsLogWrittenAnewKeepsTheBuildsSteps(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	build := setup.build
	setup.agent.SendLog(protocol.LogBytes{Assignment: build.Assignment, Fence: build.Fence, Data: []byte("compiling!")})
	setup.agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, LogBytes: 10,
		Outcome: protocol.Outcome{Verdict: "green", ExitCode: new(0)}, Stages: []byte(`{"command":93000,"compile":88000,"upload":2000}`),
	})
	setup.agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence, Bytes: 10})
	var settled protocol.Settled
	setup.agent.Read(protocol.TypeSettled, &settled)
	setup.settle(t)
	before := setup.log(t)
	require.Contains(t, before, "build steps")

	require.NoError(t, os.Remove(setup.application.Execution.Logs.Path(setup.run)))
	setup.settle(t)

	require.Equal(t, before, setup.log(t))
}

// A build whose log is short is not taken into the run's log before its deadline.
func TestAnOwedBuildLogIsNotTakenEarly(t *testing.T) {
	t.Parallel()
	setup := standbyRuled(t, nil)
	setup.endBuild(t, "compile\n", "green", 0)
	application := setup.application
	require.NoError(t, os.Remove(application.Execution.Logs.Path(setup.build.Assignment)))

	err := newUnitLogsWith(t, application, application.Execution.Mender).Settle(t.Context(), setup.run)

	require.Error(t, err)
	journal, err := setup.runs.UnitJournal(t.Context(), setup.run)
	require.NoError(t, err)
	require.False(t, journal.BuildDone)
}

// A reader of a units run gets no bytes of a journal that is still owed.
func TestAnOwedJournalGivesNoBytes(t *testing.T) {
	t.Parallel()
	setup := standbyRuled(t, nil)
	setup.endBuild(t, "compile\n", "green", 0)
	setup.settle(t)
	application := setup.application
	require.NoError(t, os.Truncate(application.Execution.Logs.Path(setup.run), 3))
	reader, err := servedBy(t, application, application.Execution.Mender).Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	_, _, err = reader.Wait(ctx, 0)

	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// A split run's log written anew has the bytes of the first one: the line with the parts it began
// with, the parts in the order they were merged and the followers' line where it stood (B163).
func TestASplitRunsLogWrittenAnewHasTheSameBytes(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, append(buildsAndTests(), api.RecipePart{Name: "lint"})...)
	split, parts := queuedSplit(t, application, commit)
	merger := newMerger(t, application)
	settle := func() {
		t.Helper()
		require.NoError(t, merger.Settle(t.Context(), split))
	}
	red := model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"}
	logged := func(part model.Run, written string) {
		t.Helper()
		log, err := application.Execution.Logs.Create(part.ID)
		require.NoError(t, err)
		_, err = log.Write([]byte(written))
		require.NoError(t, err)
		require.NoError(t, log.CloseDurably())
	}
	settle()
	logged(parts[1], "lint.go:1: unused\n")
	finishPart(t, application, parts[1], red)
	settle()
	keepFile(t, application, parts[0].ID, "sandbox/test")
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	settle()
	follower := partsOfRun(t, application, split)["service 2/2"]
	logged(follower, "--- FAIL: TestShop")
	finishPart(t, application, follower, red)
	settle()
	path := application.Execution.Logs.Path(split)
	first := fileOf(t, path)
	require.Regexp(t, `(?s)^\[builder\] 2 parts: build, lint; service waits for build\n.*unused.*build.*\[builder\] then service 1/2, service 2/2\n.*TestShop`, first)
	require.NoError(t, os.Remove(path))

	settle()

	require.Equal(t, first, fileOf(t, path))
}

// A split run's log whose writing anew failed leaves nothing the next look would trust.
func TestAFailedRebuildOfASplitRunsLogLeavesItEmpty(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	split, parts := queuedSplit(t, application, commit)
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1), Summary: "exit status 1"})
	require.NoError(t, newMerger(t, application).Settle(t.Context(), split))
	require.NoError(t, os.Remove(application.Execution.Logs.Path(split)))
	logs, err := runlog.New(&runlog.Options{DataDirectory: application.Execution.DataDirectory, Sync: func(file *os.File) error {
		information, err := file.Stat()
		if err != nil || information.Size() == 0 {
			return err
		}
		return os.ErrInvalid
	}})
	require.NoError(t, err)
	merger, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Remote: application.Execution.Remote, Logs: logs, Emitter: application.Events})
	require.NoError(t, err)

	require.Error(t, merger.Settle(t.Context(), split))

	size, err := logs.FileSize(split, 1)
	require.NoError(t, err)
	require.Zero(t, size)
}

// A units run's log whose writing anew failed, the sync of the filling of a short one too, leaves
// nothing: the next look writes it anew and does not go on from a part of it.
func TestAFailedRebuildOfAUnitsRunsLogLeavesItEmpty(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, strings.Repeat("x", 500), "red", 1)
	setup.settle(t)
	_, err := setup.application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
	path := setup.application.Execution.Logs.Path(setup.run)
	require.NoError(t, os.Remove(path))
	// the build's log lost its end too, so what is written anew is shorter than counted
	build := setup.application.Execution.Logs.PathOf(setup.build.Assignment, setup.build.Fence)
	require.NoError(t, os.Truncate(build, 100))
	logs, err := runlog.New(&runlog.Options{DataDirectory: setup.application.Execution.DataDirectory, Sync: func(*os.File) error { return os.ErrPermission }})
	require.NoError(t, err)
	writer, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: setup.runs, RunUnitRepository: setup.units, Logs: logs, Emitter: setup.application.Events})
	require.NoError(t, err)

	require.ErrorIs(t, writer.Settle(t.Context(), setup.run), os.ErrPermission)

	size, err := logs.FileSize(setup.run, 1)
	require.NoError(t, err)
	require.Zero(t, size)
	require.True(t, setup.owed(t))
}

// A paused server sends no `settled`, though the last bytes arrive over the agent's socket.
func TestAPausedServerSettlesNothing(t *testing.T) {
	t.Parallel()
	application, observer, resumes := pausedLeadingWith(t, testapplication.ExecutionOptions{OnAgents: true, AgentStandbys: true})
	assign, key := loggedRun(t, application, "some bytes")
	id := assign.Assignment
	require.Eventually(t, func() bool {
		look, err := application.Execution.Logs.Look(id, 1, uuid.Nil)
		return err == nil && !look.Claimed
	}, 3*time.Second, 10*time.Millisecond)
	require.NoError(t, os.Truncate(application.Execution.Logs.Path(id), 4))
	hello := testapplication.NewHello()
	hello.Holding = []json.RawMessage{holding(assign, 10)}
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(hello)
	var resend protocol.Resend
	agent.Read(protocol.TypeResend, &resend)
	require.Equal(t, int64(4), resend.Offset)
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)

	agent.SendLog(protocol.LogBytes{Assignment: id, Fence: assign.Fence, Offset: 4, Data: []byte(" bytes")})
	_, err := agent.Next(noEventWait) // no event says that no frame is still to come

	require.ErrorIs(t, err, testapplication.ErrNoFrame)
	resumes <- struct{}{} // the resume closes the connection (B162)
	awaitLeaderState(t, application.Leader, leadership.StateLeading)
	again := application.DialAgent(t, testapplication.AgentDial{Key: key})
	again.Hello(hello)
	var settled protocol.Settled
	again.Read(protocol.TypeSettled, &settled)
	require.Equal(t, id, settled.Assignment)
}
