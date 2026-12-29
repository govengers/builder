package service_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// unwritten is a units run on an application whose dispatcher writes no units run's log, with
// the service a test writes it with.
type unwritten struct {
	unitsRunSetup
	written *service.UnitLogService
	units   *repository.RunUnitRepository
	build   protocol.Assign
}

func unwrittenUnitsRun(t *testing.T) unwritten {
	t.Helper()
	return startedUnitsRun(t, testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: &planOf{units: 1}, UnitLogsLeft: true}))
}

// startedUnitsRun is a units run of application whose build an agent holds.
func startedUnitsRun(t *testing.T, application *testapplication.Application) unwritten {
	t.Helper()
	_, key := application.IssueAgentKey(t, "agent-1")
	agent := application.DialAgent(t, testapplication.AgentDial{Key: key})
	agent.Hello(testapplication.NewHello())
	agent.Capacity(2, 0, 0)
	projectID, commit := project(t, application)
	holdsImage(agent, projectID)
	run := requestRef(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	written, err := service.NewUnitLogService(&service.UnitLogServiceOptions{
		RunRepository: runs, RunUnitRepository: units, Logs: application.Execution.Logs, Emitter: application.Events,
	})
	require.NoError(t, err)
	setup := unwritten{unitsRunSetup: unitsRunSetup{application: application, agent: agent, key: key, run: run, commit: commit}, written: written, units: units}
	agent.Capacity(2, 2, 0)
	agent.Read(protocol.TypeAssign, &setup.build)
	return setup
}

// endBuild sends the build's log and ends it with verdict, and waits until the record has that.
func (u unwritten) endBuild(t *testing.T, log, verdict string, exit int) {
	t.Helper()
	const chunk = 64 << 10
	for offset := 0; offset < len(log); offset += chunk {
		u.agent.SendLog(protocol.LogBytes{Assignment: u.build.Assignment, Fence: u.build.Fence, Offset: int64(offset), Data: []byte(log[offset:min(offset+chunk, len(log))])})
	}
	u.agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: u.build.Assignment, Fence: u.build.Fence, LogBytes: int64(len(log)), Outcome: protocol.Outcome{Verdict: verdict, ExitCode: &exit}})
	u.agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: u.build.Assignment, Fence: u.build.Fence, Bytes: int64(len(log))})
	var settled protocol.Settled
	u.agent.Read(protocol.TypeSettled, &settled)
	u.agent.Capacity(2, 2, u.build.Seq) // the report after the build, by which units are offered
}

// settle writes the run's log as far as the record says.
func (u unwritten) settle(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if err := u.written.Settle(ctx, u.run); !service.Waits(err) {
		require.NoError(t, err)
	}
}

func (u unwritten) log(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(u.application.Execution.Logs.Path(u.run))
	require.NoError(t, err)
	return string(data)
}

// waits fails when the reader's log is complete: it must still wait for what comes.
func waits(t *testing.T, reader *service.LogReader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	size, complete, err := reader.Wait(ctx, 0)
	for err == nil && !complete {
		size, complete, err = reader.Wait(ctx, size)
	}
	require.ErrorIs(t, err, context.DeadlineExceeded, "the log answered complete at %d bytes", size)
}

// A build that failed without a decided unit leaves its run's log owed, and a reader that comes
// before anything wrote it waits for it (B128). Recovering the agents' copies, as a restart
// does, leaves the log to its one writer.
func TestAFailedBuildsLogIsOwedUntilItIsWritten(t *testing.T) {
	t.Parallel()
	setup := unwrittenUnitsRun(t)
	setup.endBuild(t, "broken\n", "red", 1)
	application := setup.application
	_, err := application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
	require.Empty(t, application.Execution.Dispatcher.RecoverCopies(t.Context()))

	pending, err := setup.written.Pending(t.Context())
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{setup.run}, pending)
	reader, err := application.Execution.LogService.Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	waits(t, reader)

	setup.settle(t)

	require.Equal(t, "broken\n", wholeLog(t, reader))
	pending, err = setup.written.Pending(t.Context())
	require.NoError(t, err)
	require.Empty(t, pending)
}

// A build whose end comes between the writer's read of it and its follow of the log is not
// waited for.
func TestABuildThatEndsBeforeItsLogIsFollowedIsCopied(t *testing.T) {
	t.Parallel()
	setup := unwrittenUnitsRun(t)
	setup.written.OnCopying(func() { setup.endBuild(t, "built\n", "green", 0) })

	setup.settle(t)

	require.Equal(t, "built\n", setup.log(t))
}

// The run's log holds the head and the tail of a long build's log, and says what it left out, so
// the units' lines come through behind it (B128).
func TestARunsLogHoldsABoundedShareOfTheBuilds(t *testing.T) {
	t.Parallel()
	setup := unwrittenUnitsRun(t)
	head, middle, tail := strings.Repeat("h", 1<<20), strings.Repeat("m", 1<<20), strings.Repeat("t", 256<<10)
	setup.endBuild(t, head+middle+tail, "red", 1)

	setup.settle(t)

	expected := head + fmt.Sprintf("\n[builder] %d bytes of the build's log were cut here; read it whole: builder log %s --build\n", len(middle), setup.run) + tail
	log := setup.log(t)
	require.Len(t, log, len(expected))
	require.True(t, log == expected, "the head, the line, the tail")
}

// A unit's attempt that ends between the reader's look at it and its follow of the attempt's log
// is not waited for.
func TestAnAttemptThatEndsBeforeItsLogIsFollowedEndsTheReader(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	_, assign := builtWithAUnit(t, agent)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/u1", "u1"), model.NewRunUnit(run, "example.com/shop/waits", "waits")}))
	move := func(change func(model.RunUnit) (model.RunUnit, error)) {
		_, err := units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, change)
		require.NoError(t, err)
	}
	move(func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
	logs := application.Execution.LogService
	logs.OnFound(func() {
		exit := 0
		agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("ok\n")})
		agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: 3, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit}})
		agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 3})
		var settled protocol.Settled
		agent.Read(protocol.TypeSettled, &settled)
		move(func(unit model.RunUnit) (model.RunUnit, error) {
			return unit.Executed(assign.Assignment, model.UnitDecision{Outcome: model.VerdictGreen})
		})
	})

	reader, err := logs.FollowUnit(t.Context(), setup.run, "u1", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	require.Equal(t, "ok\n", wholeLog(t, reader))
}

// The log of a unit no agent ran is made from the record: reading it ends nothing of the run's
// log, which a queued run has yet to write.
func TestAnAnswerMadeFromTheRecordEndsNoLog(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: &planOf{units: 1}, UnitLogsLeft: true})
	_, commit := project(t, application)
	id := requestRef(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", id, unitsDeclaration)
	require.NoError(t, err)
	run := awaitRun(t, application, id, func(model.Run) bool { return true })
	require.False(t, run.State.Ended())
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	red, err := model.NewRunUnit(run, "example.com/shop/red", "red").Decided(model.UnitDecision{
		Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: "red.go:1: undefined: x",
	})
	require.NoError(t, err)
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{red}))
	logs := application.Execution.LogService
	running, err := logs.Follow(t.Context(), id)
	require.NoError(t, err)
	defer func() { require.NoError(t, running.Close()) }()

	answer, err := logs.FollowUnit(t.Context(), id, "red", 0)
	require.NoError(t, err)
	require.Equal(t, "red.go:1: undefined: x\n", wholeLog(t, answer))
	require.NoError(t, answer.Close())

	waits(t, running)
}

// twoServers are a first server that writes no units run's log and the options of the one
// that comes after it on the same database and data directory.
func twoServers(t *testing.T) (unwritten, *testapplication.Application, testapplication.LeadingOptions) {
	t.Helper()
	options := testapplication.LeadingOptions{
		URL: maintained.Database(t), Events: &testapplication.Events{}, Installation: uuid.New(),
		Execution: testapplication.ExecutionOptions{OnAgents: true, AgentUnits: &planOf{units: 1}, UnitLogsLeft: true, DataDirectory: t.TempDir()},
	}
	first := testapplication.NewLeading(t, options)
	setup := startedUnitsRun(t, first)
	options.Events, options.Execution.UnitLogsLeft = &testapplication.Events{}, false
	return setup, first, options
}

// The log a server left unwritten is written by the next one, from the record alone, whatever
// executes runs there: a server switched back to its own executor writes it too.
func TestTheNextServerWritesTheLogItFindsOwed(t *testing.T) {
	t.Parallel()
	for name, onAgents := range map[string]bool{"agents": true, "the server's executor": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			setup, first, options := twoServers(t)
			setup.endBuild(t, "broken\n", "red", 1)
			_, err := first.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
			require.NoError(t, err)
			require.NoError(t, setup.agent.Connection.Close())
			first.Stop()
			options.Execution.OnAgents = onAgents

			restarted := testapplication.NewLeading(t, options)

			awaitSettled(t, restarted, setup.run)
			log, err := os.ReadFile(restarted.Execution.Logs.Path(setup.run))
			require.NoError(t, err)
			require.Equal(t, "broken\n", string(log))
		})
	}
}

// A build the first server left running is over once the next one, without agents, ended its
// run: its log is not waited for.
func TestAServerWithoutAgentsDoesNotWaitForABuild(t *testing.T) {
	t.Parallel()
	setup, first, options := twoServers(t)
	require.NoError(t, setup.agent.Connection.Close())
	first.Stop()
	options.Execution.OnAgents = false

	restarted := testapplication.NewLeading(t, options)

	awaitSettled(t, restarted, setup.run)
}

// The bytes of an ended build's log that its agent still owes go on arriving at the next server,
// which takes its copy up and writes the whole of it.
func TestTheNextServerTakesTheRestOfABuildsLog(t *testing.T) {
	t.Parallel()
	setup, first, options := twoServers(t)
	build := setup.build
	setup.agent.SendLog(protocol.LogBytes{Assignment: build.Assignment, Fence: build.Fence, Data: []byte("one\n")})
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		data, err := os.ReadFile(first.Execution.Logs.Path(build.Assignment))
		assert.NoError(check, err)
		assert.Equal(check, "one\n", string(data))
	}, 20*time.Second, 20*time.Millisecond)
	_, err := first.Runs.Cancel(asAdmin(t, first), setup.run)
	require.NoError(t, err)
	require.NoError(t, setup.agent.Connection.Close())
	first.Stop()

	restarted := testapplication.NewLeading(t, options)
	agent := restarted.DialAgent(t, testapplication.AgentDial{Key: setup.key})
	agent.Hello(testapplication.NewHello())
	agent.SendLog(protocol.LogBytes{Assignment: build.Assignment, Fence: build.Fence, Offset: 4, Data: []byte("two\n")})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence, Bytes: 8})

	awaitSettled(t, restarted, setup.run)
	log, err := os.ReadFile(restarted.Execution.Logs.Path(setup.run))
	require.NoError(t, err)
	require.Equal(t, "one\ntwo\n", string(log))
}

// A server that resumes after a pause asks for every log the record owes: nothing else may tell
// it of one.
func TestAResumedServerWritesTheLogsItFindsOwed(t *testing.T) {
	t.Parallel()
	url := maintained.Database(t)
	observer := connect(t, url)
	resumes := make(gate)
	application := testapplication.NewLeading(t, testapplication.LeadingOptions{
		URL: url, Events: &testapplication.Events{}, Wait: resumes.wait, Execution: testapplication.ExecutionOptions{OnAgents: true},
	})
	_, commit := project(t, application)
	run := requestRef(t, application, commit) // queued: no agent
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	_, err = application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	// the dispatcher is done with it
	application.Events.AwaitFields(t, map[string]string{"name": "run.unit_log", "run.id": run.String(), "outcome": "success"})
	terminateLockSession(t, observer, application.Leader)
	awaitLeaderState(t, application.Leader, leadership.StatePaused)
	_, err = observer.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) VALUES ($1)", run)
	require.NoError(t, err)
	resumes <- struct{}{}
	awaitLeaderState(t, application.Leader, leadership.StateLeading)

	awaitSettled(t, application, run)
}

// awaitSettled waits until the record owes the run's log no more.
func awaitSettled(t *testing.T, application *testapplication.Application, run uuid.UUID) {
	t.Helper()
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		var owed bool
		err := application.Pool.QueryRow(context.Background(), "SELECT EXISTS (SELECT 1 FROM run_unit_logs WHERE run_id = $1 AND NOT settled)", run).Scan(&owed)
		assert.NoError(check, err)
		assert.False(check, owed)
	}, 30*time.Second, 20*time.Millisecond)
}

// A log whose file lost bytes the record counts is filled up to them: what a reader has read
// stays at its offset, also what it has not yet, the lines that end later go in whole, whichever
// ended first, and the log and an event say what was lost (B128).
func TestALogThatLostCountedBytesIsFilledAndGoesOn(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "built\n", "green", 0)
	application := setup.application
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	add := func(name string) {
		unit, err := model.NewRunUnit(run, "example.com/shop/"+name, name).Decided(model.UnitDecision{
			Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: name + ".go:1: undefined: x",
		})
		require.NoError(t, err)
		require.NoError(t, setup.units.Insert(t.Context(), []model.RunUnit{unit}))
	}
	add("first")
	require.True(t, service.Waits(setup.written.Settle(t.Context(), setup.run)), "the run still runs")
	read := journalRead(t, application, setup.run)
	length := len(setup.log(t))
	add("earlier")
	_, err := application.Pool.Exec(t.Context(), "UPDATE run_units SET decided_at = decided_at - interval '1 minute' WHERE unit = 'example.com/shop/earlier'")
	require.NoError(t, err)
	require.NoError(t, os.Truncate(application.Execution.Logs.Path(setup.run), 3))
	_, err = application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)

	setup.settle(t)

	log := setup.log(t)
	require.Contains(t, log[:length], "bytes of this log were lost here")
	require.True(t, strings.HasPrefix(log[length:], "[builder] FAIL example.com/shop/earlier "), "%q", log[length:])
	require.Equal(t, log[length:], (<-read)[length:], "the reader goes on at its offset")
	application.Events.AwaitFields(t, map[string]string{"name": "run.unit_log", "run.id": setup.run.String(), "outcome": "failure"})
}

// A file lost while the build's head is copied goes on at the build's right byte.
func TestALogLostWhileItsBuildIsCopiedGoesOnAtItsByte(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	head := strings.Repeat("0123456789\n", 40)
	setup.agent.SendLog(protocol.LogBytes{Assignment: setup.build.Assignment, Fence: setup.build.Fence, Data: []byte(head)})
	path := setup.application.Execution.Logs.Path(setup.run)
	require.Eventually(t, func() bool {
		if !service.Waits(setup.written.Settle(context.Background(), setup.run)) {
			return false
		}
		data, err := os.ReadFile(path) //nolint:gosec // G304: the test's own log
		return err == nil && len(data) == len(head)
	}, 20*time.Second, 50*time.Millisecond)
	require.NoError(t, os.Remove(path))
	setup.endBuild(t, head+"tail\n", "red", 1)
	_, err := setup.application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)

	setup.settle(t)

	log := setup.log(t)
	require.Equal(t, head+"tail\n", log, "written anew from the build's log")
}

// A server that took over without the units run's file writes it anew: the build's share and the
// lines the record counts, byte for byte, and goes on behind them.
func TestAUnitsRunsLostLogIsWrittenAnew(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "built\n", "green", 0)
	application := setup.application
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	add := func(name string) {
		unit, err := model.NewRunUnit(run, "example.com/shop/"+name, name).Decided(model.UnitDecision{
			Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: name + ".go:1: undefined: x",
		})
		require.NoError(t, err)
		require.NoError(t, setup.units.Insert(t.Context(), []model.RunUnit{unit}))
	}
	add("first")
	require.True(t, service.Waits(setup.written.Settle(t.Context(), setup.run)), "the run still runs")
	before := setup.log(t)
	require.Contains(t, before, "example.com/shop/first")
	require.NoError(t, os.Remove(application.Execution.Logs.Path(setup.run)))
	add("second")
	_, err := application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)

	setup.settle(t)

	log := setup.log(t)
	require.True(t, strings.HasPrefix(log, before), "%q", log)
	require.True(t, strings.HasPrefix(log[len(before):], "[builder] FAIL example.com/shop/second "), "%q", log)
}

// A log written while the record cannot take its end is settled by the next attempt.
func TestALogWhoseEndTheRecordRefusedIsSettledLater(t *testing.T) {
	t.Parallel()
	setup := unwrittenUnitsRun(t)
	setup.endBuild(t, "broken\n", "red", 1)
	application := setup.application
	_, err := application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), `
		CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'refused'; END $$;
		CREATE TRIGGER refuse BEFORE UPDATE ON run_unit_logs FOR EACH ROW WHEN (NEW.settled) EXECUTE FUNCTION refuse()`)
	require.NoError(t, err)
	require.ErrorContains(t, setup.written.Settle(t.Context(), setup.run), "refused")
	_, err = application.Pool.Exec(t.Context(), "DROP TRIGGER refuse ON run_unit_logs")
	require.NoError(t, err)

	setup.settle(t)

	require.Equal(t, "broken\n", setup.log(t))
	awaitSettled(t, application, setup.run)
}

// A resynchronisation takes up an owed log that nothing works on, so a reader that comes then
// is not left waiting.
func TestAResynchronisationWritesTheLogsItFindsOwed(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit) // queued: no agent
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	_, err = application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)
	application.Events.AwaitFields(t, map[string]string{"name": "run.unit_log", "run.id": run.String(), "outcome": "success"})
	// No change of the run is left on its way to the dispatcher: the feed delivers in the order of
	// the commits, so a later run's change comes after all of them.
	later := requestRef(t, application, commit)
	application.Events.AwaitFields(t, map[string]string{"name": "run.change", "run.id": later.String()})
	require.Eventually(t, application.Execution.Dispatcher.ChangesHandled, testapplication.AwaitDeadline, 5*time.Millisecond)
	time.Sleep(time.Second) //nolint:forbidigo // whatever those changes set off besides has this long
	_, err = application.Pool.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) VALUES ($1)", run)
	require.NoError(t, err)

	application.Execution.Dispatcher.Resynchronise(t.Context())

	awaitSettled(t, application, run)
}

// The dispatcher hearing of a units run's end does not complete its log while it is owed: only
// its writer does, however often it fails.
func TestAnOwedLogIsNotEndedByTheRunsEnd(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit) // queued: no agent
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	_, err = application.Pool.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) VALUES ($1)", run)
	require.NoError(t, err)
	// the log cannot be opened: every attempt to write it fails
	require.NoError(t, os.MkdirAll(application.Execution.Logs.Path(run), 0o750))
	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	_, err = application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)

	waits(t, reader)
	require.NoError(t, os.Remove(application.Execution.Logs.Path(run)))
	require.Empty(t, wholeLog(t, reader))
}

// A fill is not on disk until it is synced. Where its sync fails, the log is as short as before
// and the next look fills it anew; where it cannot be cut back either, the log is not ended until
// a sync succeeds.
func TestALogIsNotEndedOverAFillNoSyncVouchedFor(t *testing.T) {
	for name, scene := range map[string]struct {
		close bool // the file is closed under the failing sync, so it cannot be cut back
		left  int
	}{
		"cut back":             {left: 3},
		"cannot be cut either": {close: true, left: 500},
	} {
		t.Run(name, func(t *testing.T) {
			ruled := newRuled(t)
			ruled.endBuild(t, strings.Repeat("x", 500), "red", 1)
			ruled.settle(t)
			_, err := ruled.application.Runs.Finish(t.Context(), ruled.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
			require.NoError(t, err)
			require.NoError(t, os.Truncate(ruled.application.Execution.Logs.Path(ruled.run), 3))
			syncs := 0
			logs, err := runlog.New(&runlog.Options{DataDirectory: ruled.application.Execution.DataDirectory, Sync: func(file *os.File) error {
				syncs++
				if syncs == 1 {
					return file.Sync() // the note's; the newline's is the first to fail
				}
				if scene.close && syncs == 2 {
					require.NoError(t, file.Close())
				}
				return os.ErrPermission
			}})
			require.NoError(t, err)
			writer, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: ruled.runs, RunUnitRepository: ruled.units, Logs: logs, Emitter: ruled.application.Events})
			require.NoError(t, err)

			require.ErrorIs(t, writer.Settle(t.Context(), ruled.run), os.ErrPermission)
			require.Len(t, ruled.log(t), scene.left)
			require.ErrorIs(t, writer.Settle(t.Context(), ruled.run), os.ErrPermission)
			require.True(t, ruled.owed(t))
			require.Len(t, ruled.log(t), scene.left)

			ruled.settle(t)
			require.False(t, ruled.owed(t))
			require.Len(t, ruled.log(t), 500)
		})
	}
}

// While a fill keeps failing, the worker says so at its own rate, with the bytes missing; the
// loss is one event, after the fill that succeeded.
func TestALossIsOneEventHoweverOftenItsFillFails(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, strings.Repeat("x", 500), "red", 1)
	setup.settle(t)
	_, err := setup.application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
	require.NoError(t, os.Truncate(setup.application.Execution.Logs.Path(setup.run), 3))
	refused := make(chan struct{}, 1)
	var allowed atomic.Bool
	logs, err := runlog.New(&runlog.Options{DataDirectory: setup.application.Execution.DataDirectory, Sync: func(file *os.File) error {
		if allowed.Load() {
			return file.Sync()
		}
		select {
		case refused <- struct{}{}:
		default:
		}
		return os.ErrPermission
	}})
	require.NoError(t, err)
	writer, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: setup.runs, RunUnitRepository: setup.units, Logs: logs, Emitter: setup.application.Events})
	require.NoError(t, err)
	before := len(setup.application.Events.Matching("name", "run.unit_log"))
	ctx, stop := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	defer workers.Wait()
	defer stop()

	writer.Submit(ctx, setup.run, workers.Go)
	tried := func() {
		t.Helper()
		select {
		case <-refused:
		case <-time.After(testapplication.AwaitDeadline):
			t.Fatal("no fill was tried")
		}
	}
	for range 3 { // the worker comes back by itself
		tried()
	}
	failing := setup.application.Events.Matching("name", "run.unit_log")[before:]
	require.Len(t, failing, 1)
	require.NotContains(t, failing[0], "log")
	require.Contains(t, fmt.Sprint(failing[0]), "lost 497 bytes")

	allowed.Store(true)
	writer.Submit(ctx, setup.run, workers.Go)
	workers.Wait()
	require.False(t, setup.owed(t))
	var losses []any
	for _, event := range setup.application.Events.Matching("name", "run.unit_log")[before:] {
		if loss, found := event["log"]; found {
			losses = append(losses, loss)
		}
	}
	require.Equal(t, []any{map[string]any{"lost_bytes": int64(497)}}, losses)
}
