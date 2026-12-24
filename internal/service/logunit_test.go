package service_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// wholeLog reads a log to its end.
func wholeLog(t *testing.T, reader *service.LogReader) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var log []byte
	for {
		size, complete, err := reader.Wait(ctx, int64(len(log)))
		require.NoError(t, err)
		chunk := make([]byte, size-int64(len(log)))
		if len(chunk) > 0 {
			_, err = reader.ReadAt(chunk, int64(len(log)))
			require.NoError(t, err)
			log = append(log, chunk...)
		}
		if complete && int64(len(log)) == size {
			return string(log)
		}
	}
}

// A unit's log is its assignment's: followed while the agent runs it, ending with the attempt
// (B128). One no agent ran answers from the record; one that waits has none yet.
func TestAUnitsLogIsFollowedToItsEnd(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	_, assign := builtWithAUnit(t, agent)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	compileRed, err := model.NewRunUnit(run, "example.com/shop/red", "red").Decided(model.UnitDecision{
		Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: "red.go:1: undefined: x",
	})
	require.NoError(t, err)
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{
		model.NewRunUnit(run, "example.com/shop/u1", "u1"), model.NewRunUnit(run, "example.com/shop/waits", "waits"), compileRed,
	}))
	move := func(change func(model.RunUnit) (model.RunUnit, error)) {
		_, err := units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, change)
		require.NoError(t, err)
	}
	move(func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
	logs := application.Execution.LogService
	follow := func(name string) *service.LogReader {
		reader, err := logs.FollowUnit(t.Context(), setup.run, name, 0)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reader.Close()) })
		return reader
	}

	running := follow("u1")
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("=== RUN TestA\n")})
	exit := 1
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: 14,
		Outcome: protocol.Outcome{Verdict: "red", ExitCode: &exit},
	})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	move(func(unit model.RunUnit) (model.RunUnit, error) {
		return unit.Executed(assign.Assignment, model.UnitDecision{Outcome: model.VerdictRed})
	})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 14})

	require.Equal(t, "=== RUN TestA\n", wholeLog(t, running))
	ending, err := running.Ended(t.Context())
	require.NoError(t, err)
	require.Equal(t, service.LogEnding{State: model.RunStateFinished, Verdict: model.VerdictRed, ExitCode: new(1)}, ending)
	require.Equal(t, "=== RUN TestA\n", wholeLog(t, follow("example.com/shop/u1")), "and again once it is over")
	require.Equal(t, "red.go:1: undefined: x\n", wholeLog(t, follow("red")))
	for _, directory := range []string{"./red", "red/", "./red/"} {
		require.Equal(t, "red.go:1: undefined: x\n", wholeLog(t, follow(directory)), directory)
	}
	for _, name := range []string{"waits", "nothing"} {
		_, err = logs.FollowUnit(t.Context(), setup.run, name, 0)
		require.ErrorIs(t, err, model.ErrNotFound, name)
	}
	_, err = logs.FollowUnit(t.Context(), uuid.New(), "u1", 0)
	require.ErrorIs(t, err, model.ErrNotFound)
}

// A unit's log opens with its attempt and its generation; a reader that comes back naming an
// earlier generation, the attempt taken again since, gets the log from its beginning and is told
// (B128).
func TestAReaderOfAnEarlierGenerationStartsOver(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	_, assign := builtWithAUnit(t, agent)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/u1", "u1")}))
	_, err = units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
	require.NoError(t, err)
	fence := assign.Fence
	write := func(data string) {
		agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: fence, Data: []byte(data)})
	}
	// read answers the opening frame and the first bytes of a connection with query
	read := func(query string) (string, string) {
		address := "ws" + strings.TrimPrefix(application.Server.URL, "http") + "/api/v1/runs/" + setup.run.String() + "/unit-log?unit=u1" + query
		connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
		require.NoError(t, err)
		defer func() { _ = connection.Close() }()
		require.NoError(t, response.Body.Close())
		require.NoError(t, connection.SetReadDeadline(time.Now().Add(20*time.Second)))
		_, opened, err := connection.ReadMessage()
		require.NoError(t, err)
		_, data, err := connection.ReadMessage()
		require.NoError(t, err)
		return string(opened), string(data)
	}

	write("the first agent's line\n")
	opened, data := read("")
	require.JSONEq(t, `{"type":"opened","attempt":1,"generation":1}`, opened)
	require.Equal(t, "the first agent's line\n", data)
	retake(t, application, setup.run, assign.Assignment, nil)
	fence = 2
	write("the second agent's lines, longer than before\n")

	for _, stale := range []string{"&attempt=1&generation=1&offset=4", "&attempt=1&generation=x&offset=4"} {
		opened, data = read(stale) // an offset counts only with its generation
		require.JSONEq(t, `{"type":"opened","attempt":1,"generation":2,"restarted":true}`, opened, stale)
		require.Equal(t, "the second agent's lines, longer than before\n", data, stale)
	}
	require.Equal(t, "the second agent's lines, longer than before\n", data)
	// without a generation the offset is one into the present log (`log --unit --offset`)
	for _, present := range []string{"&attempt=1&generation=2&offset=4", "&attempt=1&offset=4"} {
		opened, data = read(present)
		require.JSONEq(t, `{"type":"opened","attempt":1,"generation":2}`, opened, present)
		require.Equal(t, "second agent's lines, longer than before\n", data, present)
	}
}

// An attempt and a build that timed out end as timed out (B132).
func TestAUnitsAndABuildsEndSayTheyTimedOut(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	build, assign := builtWithAUnit(t, agent)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/u1", "u1")}))
	move := func(change func(model.RunUnit) (model.RunUnit, error)) {
		_, err := units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, change)
		require.NoError(t, err)
	}
	move(func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, Outcome: protocol.Outcome{Verdict: "red", TimedOut: true}})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	move(func(unit model.RunUnit) (model.RunUnit, error) {
		return unit.Executed(assign.Assignment, model.UnitDecision{Outcome: model.VerdictRed})
	})
	logs := application.Execution.LogService

	reader, err := logs.FollowUnit(t.Context(), setup.run, "u1", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	wholeLog(t, reader)
	ending, err := reader.Ended(t.Context())
	require.NoError(t, err)
	require.True(t, ending.TimedOut)
	require.Equal(t, "unit", reader.Kind)

	_, err = application.Pool.Exec(t.Context(), "UPDATE assignments SET verdict = 'red', timed_out = true WHERE id = $1", build.Assignment)
	require.NoError(t, err)
	whole, err := logs.FollowBuild(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, whole.Close()) }()
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence})
	wholeLog(t, whole)
	ending, err = whole.Ended(t.Context())
	require.NoError(t, err)
	require.True(t, ending.TimedOut)
	require.Equal(t, "build", whole.Kind)

	// the frame on the wire names its kind: CLI and page tell a build's end from a unit's by it
	address := "ws" + strings.TrimPrefix(application.Server.URL, "http") + "/api/v1/runs/" + setup.run.String() + "/build-log"
	connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.NoError(t, err)
	defer func() { _ = connection.Close() }()
	require.NoError(t, response.Body.Close())
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(20*time.Second)))
	_, _, err = connection.ReadMessage() // opened
	require.NoError(t, err)
	_, message, err := connection.ReadMessage()
	require.NoError(t, err)
	require.JSONEq(t, `{"type":"end","kind":"build","state":"finished","verdict":"red","exitCode":0,"timedOut":true,"offset":0,"generation":1}`, string(message))
}

// A reader that stays connected while its unit is taken again gets no end frame: its stream
// closes as one to resume, so it never reads another agent's verdict over the bytes it has. One
// that comes back while the unit waits for its next agent waits too (B128, B143).
func TestAReaderOfAUnitTakenBackComesBackForTheNextLog(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	_, assign := builtWithAUnit(t, agent)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/u1", "u1")}))
	move := func(change func(model.RunUnit) (model.RunUnit, error)) {
		_, err := units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, change)
		require.NoError(t, err)
	}
	take := func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) }
	move(take)
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("a\n")})
	running, err := application.Execution.LogService.FollowUnit(t.Context(), setup.run, "u1", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, running.Close()) }()
	_, _, err = running.Wait(t.Context(), 0)
	require.NoError(t, err)
	// caught up and waiting, it has read nothing over this connection
	address := "ws" + strings.TrimPrefix(application.Server.URL, "http") + "/api/v1/runs/" + setup.run.String() + "/unit-log?unit=u1&generation=1&offset=2"
	connection, response, err := websocket.DefaultDialer.DialContext(t.Context(), address, http.Header{"Authorization": {"Bearer " + testapplication.AdminKey}})
	require.NoError(t, err)
	defer func() { _ = connection.Close() }()
	require.NoError(t, response.Body.Close())
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(20*time.Second)))
	_, _, err = connection.ReadMessage() // opened
	require.NoError(t, err)

	move(func(unit model.RunUnit) (model.RunUnit, error) { return unit.AgentLost(assign.Assignment) })
	_, err = application.Execution.LogService.FollowUnit(t.Context(), setup.run, "u1", 0)
	require.ErrorIs(t, err, service.ErrUnitWaits)

	_, _, err = connection.ReadMessage()
	var closed *websocket.CloseError
	require.ErrorAs(t, err, &closed)
	require.Equal(t, websocket.CloseTryAgainLater, closed.Code, closed.Text)
	_, _, err = running.Wait(t.Context(), 2)
	require.ErrorIs(t, err, service.ErrTakenBack)
}

// A prune announced for a units run ends the readers of its units' and its build's logs, which
// lie among the run's files (B75).
func TestAPruneOfARunEndsTheReadersOfItsUnitsAndBuild(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	_, assign := builtWithAUnit(t, agent)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/u1", "u1")}))
	_, err = units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
	require.NoError(t, err)
	logs := application.Execution.LogService
	unit, err := logs.FollowUnit(t.Context(), setup.run, "u1", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, unit.Close()) }()
	build, err := logs.FollowBuild(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, build.Close()) }()

	application.Execution.Logs.Prune(setup.run)
	defer application.Execution.Logs.Unprune(setup.run)

	for _, reader := range []*service.LogReader{unit, build} {
		require.True(t, reader.Pruned(), reader.Kind)
		require.False(t, reader.AdmitEnd(), reader.Kind)
	}
}

// Whoever opens a build's or a unit's log once its copy has closed gets it whole and its end, also
// where the run was cancelled and the execution ended without a result (B128): the reader judges
// the end by the record, not by what was told to the readers there were.
func TestAnExecutionsLogOpenedAfterItsCopyClosedEnds(t *testing.T) {
	t.Parallel()
	for name, ofUnit := range map[string]bool{"build": false, "unit": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
			application, agent := setup.application, setup.agent
			var assign protocol.Assign
			if ofUnit {
				_, assign = builtWithAUnit(t, agent)
				units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
				require.NoError(t, err)
				run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
				require.NoError(t, units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/u1", "u1")}))
				_, err = units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
				require.NoError(t, err)
			} else {
				agent.Capacity(2, 2, 0)
				agent.Read(protocol.TypeAssign, &assign)
			}
			agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("half a line")})
			_, err := application.Runs.Cancel(asAdmin(t, application), setup.run)
			require.NoError(t, err)
			agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: assign.Fence, Bytes: 11})
			require.Eventually(t, func() bool {
				look, err := application.Execution.Logs.Look(assign.Assignment, assign.Fence, setup.run)
				return err == nil && !look.Claimed && look.Size == 11 && look.Changed == nil // no writer and no reader is left
			}, time.Minute, 10*time.Millisecond)

			logs := application.Execution.LogService
			var reader *service.LogReader
			if ofUnit {
				reader, err = logs.FollowUnit(t.Context(), setup.run, "u1", 0)
			} else {
				reader, err = logs.FollowBuild(t.Context(), setup.run)
			}
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()

			require.Equal(t, "half a line", wholeLog(t, reader))
			ending, err := reader.Ended(t.Context())
			require.NoError(t, err)
			require.NotContains(t, []model.Verdict{model.VerdictGreen, model.VerdictRed}, ending.Verdict, "no result")
			if ofUnit {
				require.Equal(t, model.RunStateCancelled, ending.State)
			}
		})
	}
}
