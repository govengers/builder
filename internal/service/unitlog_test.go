package service_test

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// A units run's log is the leader's (B128): the build's log, then a line per unit in the
// order they end and a red one's log, written once however often the leader looks.
func TestAUnitsRunsLogIsTheLeaders(t *testing.T) {
	t.Parallel()
	setup := unitsRunWith(t, &planOf{units: 1}, nil, testapplication.NewHello())
	application, agent := setup.application, setup.agent
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	logs := application.Execution.LogService

	agent.Capacity(2, 2, 0)
	var build, assign protocol.Assign
	agent.Read(protocol.TypeAssign, &build)
	running, err := logs.Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, running.Close()) }()
	agent.SendLog(protocol.LogBytes{Assignment: build.Assignment, Fence: build.Fence, Data: []byte("compiling!")})
	exit := 0
	agent.Send(protocol.Finished{
		Type: protocol.TypeFinished, Assignment: build.Assignment, Fence: build.Fence, LogBytes: 10, Outcome: protocol.Outcome{Verdict: "green", ExitCode: &exit},
		Stages: json.RawMessage(`{"command":93000,"compile":88000,"upload":2000}`),
	})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: build.Assignment, Fence: build.Fence, Bytes: 10})
	agent.Capacity(2, 2, build.Seq)
	agent.Read(protocol.TypeAssign, &assign)

	run := awaitRun(t, application, setup.run, func(model.Run) bool { return true })
	compileRed, err := model.NewRunUnit(run, "example.com/shop/broken", "broken").Decided(model.UnitDecision{
		Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: "broken.go:1: undefined: x",
	})
	require.NoError(t, err)
	require.NoError(t, units.Insert(t.Context(), []model.RunUnit{compileRed, model.NewRunUnit(run, "example.com/shop/u1", "u1")}))
	logHolds := func(text string) {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			data, err := os.ReadFile(application.Execution.Logs.Path(setup.run))
			assert.NoError(check, err)
			assert.Contains(check, string(data), text)
		}, 20*time.Second, 20*time.Millisecond)
	}
	logHolds("broken.go:1: undefined: x\n") // while the other unit still waits

	move := func(change func(model.RunUnit) (model.RunUnit, error)) {
		_, err := units.Move(t.Context(), setup.run, "example.com/shop/u1", 1, change)
		require.NoError(t, err)
	}
	move(func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: assign.Fence, Data: []byte("--- FAIL: TestA\n")})
	exit = 1
	agent.Send(protocol.Finished{Type: protocol.TypeFinished, Assignment: assign.Assignment, Fence: assign.Fence, LogBytes: 16, Outcome: protocol.Outcome{Verdict: "red", ExitCode: &exit}})
	var settled protocol.Settled
	agent.Read(protocol.TypeSettled, &settled)
	move(func(unit model.RunUnit) (model.RunUnit, error) {
		return unit.Executed(assign.Assignment, model.UnitDecision{Outcome: model.VerdictRed})
	})
	logHolds("--- FAIL: TestA\n")
	_, err = application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)

	whole := wholeLog(t, running)
	pending, err := units.Unlogged(t.Context(), setup.run)
	require.NoError(t, err)
	require.Empty(t, pending, "every line is marked")
	lines := strings.Split(strings.TrimSuffix(whole, "\n"), "\n")
	require.Len(t, lines, 6, whole)
	require.Equal(t, "compiling!", lines[0], "the steps are on a line of their own")
	require.Equal(t, "[builder] build steps: command 1m33s, compile 1m28s, upload 2s", lines[1])
	lines = slices.Delete(lines, 1, 2)
	require.Equal(t, "[builder] FAIL example.com/shop/broken (compile failed) - whole log: builder log "+setup.run.String()+" --unit example.com/shop/broken", lines[1])
	require.Equal(t, "broken.go:1: undefined: x", lines[2])
	require.Regexp(t, `^\[builder\] FAIL example\.com/shop/u1 on agent-1 - whole log: builder log `, lines[3])
	require.Equal(t, "--- FAIL: TestA", lines[4])

	// The first server is stopped first: a look it still has to make would write the same file in
	// the same store, where the one that takes over is another process with its own.
	application.Stop()
	// A server that takes over without the file claims every log the writing anew takes before it
	// makes a line: the build's and each red unit's at once (B163).
	mender, err := service.NewLogMender(application.Execution.Logs, nil)
	require.NoError(t, err)
	var claims [][]service.OwedLog
	mender.OnClaim(func(logs []service.OwedLog) { claims = append(claims, logs) })
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	anew, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: runs, RunUnitRepository: units, Logs: application.Execution.Logs, Emitter: application.Events, Mender: mender})
	require.NoError(t, err)
	require.NoError(t, os.Remove(application.Execution.Logs.Path(setup.run)))
	_, err = application.Pool.Exec(t.Context(), "UPDATE run_unit_logs SET settled = false WHERE run_id = $1", setup.run)
	require.NoError(t, err)

	require.NoError(t, anew.Settle(t.Context(), setup.run))

	require.NotEmpty(t, claims)
	require.Len(t, claims[0], 2, "the build's and the red unit's")
}
