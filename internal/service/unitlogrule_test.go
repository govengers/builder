package service_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testwait"
)

// ruled is a units run whose log is written by services that hear no signal: their logs are not
// the ones the server's writers write through, and nothing submits to them.
type ruled struct {
	unwritten
	runs *repository.RunRepository
}

// watching starts a writer that only lists the owed logs and looks at them, and answers its logs
// and its stop.
func (r ruled) watching(t *testing.T, options runlog.Options) (*runlog.Logs, *service.UnitLogService, func()) {
	t.Helper()
	options.DataDirectory, options.Head, options.Tail = r.application.Execution.DataDirectory, 64, 48
	logs, err := runlog.New(&options)
	require.NoError(t, err)
	written, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: r.runs, RunUnitRepository: r.units, Logs: logs, Emitter: r.application.Events})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	var working sync.WaitGroup
	written.Relist(ctx, working.Go)
	return logs, written, func() {
		cancel()
		working.Wait()
	}
}

func (r ruled) owed(t *testing.T) bool {
	t.Helper()
	owed, err := logOwed(t.Context(), r.application, r.run)
	require.NoError(t, err)
	return owed
}

// completes waits until the record owes the run's log no more; the ladder alone gets it there.
func (r ruled) completes(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		owed, err := logOwed(context.Background(), r.application, r.run)
		return err == nil && !owed
	}, 45*time.Second, 100*time.Millisecond)
}

func (r ruled) decideAndFinish(t *testing.T) {
	t.Helper()
	run := awaitRun(t, r.application, r.run, func(model.Run) bool { return true })
	var units []model.RunUnit
	for _, name := range []string{"a", "b"} {
		unit, err := model.NewRunUnit(run, "example.com/shop/"+name, name).Decided(model.UnitDecision{
			Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: name + ".go:1: undefined: x",
		})
		require.NoError(t, err)
		units = append(units, unit)
	}
	require.NoError(t, r.units.Insert(t.Context(), units))
	_, err := r.application.Runs.Finish(t.Context(), r.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
}

func newRuled(t *testing.T) ruled {
	t.Helper()
	setup := unwrittenUnitsRun(t)
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: setup.application.Pool, Auditor: setup.application.Audit})
	require.NoError(t, err)
	return ruled{unwritten: setup, runs: runs}
}

// logOwed says whether the server still owes the log of the units run (B128).
func logOwed(ctx context.Context, application *testapplication.Application, run uuid.UUID) (bool, error) {
	var owed bool
	err := application.Pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM run_unit_logs WHERE run_id = $1 AND NOT settled)", run).Scan(&owed)
	return owed, err
}

var buildOutput = strings.Repeat("built by the build\n", 8)

// noClockListing is how long a log stays owed for a test to say that nothing lists by the clock.
// No event says that of a clock: it is real time, long for a listing a loaded host delays.
const noClockListing = 10 * time.Second

// The record says which logs are owed and the writer alone decides: a log whose every signal is
// lost, its debt one the writer never listed, completes after the listing of a resume or a
// resynchronisation, and not before: nothing lists by the clock (B1, B128).
func TestAnOwedLogWithoutASignalCompletesAfterTheNextListing(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	owe := func(statement string) {
		_, err := setup.application.Pool.Exec(t.Context(), statement, setup.run)
		require.NoError(t, err)
	}
	owe("DELETE FROM run_unit_logs WHERE run_id = $1") // the writer begins with nothing owed
	logs, written, stop := setup.watching(t, runlog.Options{})
	defer stop()
	require.Eventually(t, func() bool { return !written.Lists() }, testapplication.AwaitDeadline, 10*time.Millisecond, "its first listing")

	setup.endBuild(t, buildOutput, "green", 0)
	owe("INSERT INTO run_unit_logs (run_id) VALUES ($1) ON CONFLICT DO NOTHING")
	setup.decideAndFinish(t)
	testwait.Never(t, func() bool {
		owed, err := logOwed(context.Background(), setup.application, setup.run)
		return err == nil && !owed
	}, noClockListing, 100*time.Millisecond)
	require.True(t, setup.owed(t))

	var listing sync.WaitGroup
	defer listing.Wait()
	written.Relist(t.Context(), listing.Go)

	setup.completes(t)
	log, err := os.ReadFile(logs.Path(setup.run))
	require.NoError(t, err)
	require.Contains(t, string(log), "built by the build\n")
	require.Contains(t, string(log), "--unit example.com/shop/b\n", "the line names where the whole log is")
}

// refusedRead is one case's own units run, its build ended green and its units decided, with the
// log the record makes of it and the ways to refuse a read of it.
type refusedRead struct {
	setup     ruled
	directory string
	expected  []byte
	// afresh puts the log back to nothing written, owed
	afresh func()
	// partly leaves the log as a server that stopped where a write holds part left it
	partly func(part string)
}

func newRefusedRead(t *testing.T) refusedRead {
	t.Helper()
	setup := newRuled(t)
	setup.endBuild(t, buildOutput, "green", 0)
	setup.decideAndFinish(t)
	application := setup.application
	directory := application.Execution.Logs.Directory(setup.run)
	afresh := func() {
		require.NoError(t, os.RemoveAll(directory))
		_, err := application.Pool.Exec(t.Context(), "DELETE FROM run_unit_lines")
		require.NoError(t, err)
		_, err = application.Pool.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) VALUES ($1) ON CONFLICT (run_id) DO UPDATE SET settled = false, length = 0, build_done = false", setup.run)
		require.NoError(t, err)
	}
	afresh()
	logs, _, stop := setup.watching(t, runlog.Options{})
	setup.completes(t)
	stop()
	expected, err := os.ReadFile(logs.Path(setup.run))
	require.NoError(t, err)

	// partly leaves the log as a server that stopped where a write holds part left it
	partly := func(part string) {
		disk := errors.New("the disk failed")
		refused, err := runlog.New(&runlog.Options{DataDirectory: application.Execution.DataDirectory, Head: 64, Tail: 48, Write: func(file *os.File, data []byte) (int, error) {
			if strings.Contains(string(data), part) {
				return 0, disk
			}
			return file.Write(data)
		}})
		require.NoError(t, err)
		once, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: setup.runs, RunUnitRepository: setup.units, Logs: refused, Emitter: application.Events})
		require.NoError(t, err)
		require.ErrorIs(t, once.Settle(t.Context(), setup.run), disk)
	}
	return refusedRead{setup: setup, directory: directory, expected: expected, afresh: afresh, partly: partly}
}

// sizes is the size of the run's log, if there is one.
func (r refusedRead) sizes(t *testing.T) map[string]int64 {
	t.Helper()
	found := map[string]int64{}
	information, err := os.Stat(filepath.Join(r.directory, "log"))
	if !errors.Is(err, fs.ErrNotExist) {
		require.NoError(t, err)
		found["log"] = information.Size()
	}
	return found
}

// unreadable takes every permission off path, and gives them back.
func unreadable(t *testing.T, path string) (restore func()) {
	t.Helper()
	require.NoError(t, os.Chmod(path, 0))
	return func() { require.NoError(t, os.Chmod(path, 0o600)) }
}

// hidden renames table away, and back.
func (r refusedRead) hidden(t *testing.T, table string) (restore func()) {
	t.Helper()
	rename := func(from, to string) {
		_, err := r.setup.application.Pool.Exec(t.Context(), "ALTER TABLE "+from+" RENAME TO "+to)
		require.NoError(t, err)
	}
	rename(table, table+"_gone")
	return func() { rename(table+"_gone", table) }
}

// counted refuses each read of the table and counts it (a sequence's number stays taken when
// its statement fails), and gives the table back only after the third: the writer keeps trying
// for as long as the read is refused, which its events say no more of after the first failure.
func (r refusedRead) counted(t *testing.T, table string) (restore func()) {
	t.Helper()
	execute := func(statements ...string) {
		for _, statement := range statements {
			_, err := r.setup.application.Pool.Exec(t.Context(), statement)
			require.NoError(t, err)
		}
	}
	execute("ALTER TABLE "+table+" RENAME TO "+table+"_gone", "CREATE SEQUENCE looks",
		"CREATE VIEW "+table+" AS SELECT * FROM "+table+"_gone WHERE 1 / (nextval('looks') * 0) = 1")
	return func() {
		require.Eventually(t, func() bool {
			var looks int
			err := r.setup.application.Pool.QueryRow(t.Context(), "SELECT last_value FROM looks WHERE is_called").Scan(&looks)
			return err == nil && looks >= 3
		}, testapplication.AwaitDeadline, 5*time.Millisecond, "the writer gave up on %s while it could not be read", table)
		execute("DROP VIEW "+table, "DROP SEQUENCE looks", "ALTER TABLE "+table+"_gone RENAME TO "+table)
	}
}

// A read that fails is no answer: nothing is cut, settled or marked from what could not be read,
// and the log completes with the same bytes once it can. Each case is a run and a database
// of its own: they run beside each other.
func TestARefusedReadLosesNothingOfAnOwedLog(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads a file whatever its mode")
	}
	cases := []struct {
		name string
		// fresh begins with an empty log: the build's is read only before the units' lines
		fresh  bool
		refuse func(t *testing.T, reading refusedRead) (restore func())
	}{
		{name: "the run's log", refuse: func(t *testing.T, reading refusedRead) func() {
			return unreadable(t, filepath.Join(reading.directory, "log"))
		}},
		{name: "the build's log", fresh: true, refuse: func(t *testing.T, reading refusedRead) func() {
			return unreadable(t, reading.setup.application.Execution.Logs.Path(reading.setup.build.Assignment))
		}},
		{name: "the owed logs", refuse: func(t *testing.T, reading refusedRead) func() { return reading.hidden(t, "run_unit_logs") }},
		{name: "the runs", refuse: func(t *testing.T, reading refusedRead) func() { return reading.hidden(t, "runs") }},
		{name: "the assignments", refuse: func(t *testing.T, reading refusedRead) func() { return reading.hidden(t, "assignments") }},
		{name: "the units", refuse: func(t *testing.T, reading refusedRead) func() { return reading.counted(t, "run_units") }},
		{name: "the lines written", refuse: func(t *testing.T, reading refusedRead) func() { return reading.hidden(t, "run_unit_lines") }},
	}
	for _, refused := range cases {
		t.Run(refused.name, func(t *testing.T) {
			t.Parallel()
			reading := newRefusedRead(t)
			setup, application := reading.setup, reading.setup.application
			reading.afresh()
			if !refused.fresh {
				reading.partly("shop/b")
			}
			before := reading.sizes(t)
			restore := refused.refuse(t, reading)
			met := refusals(application.Events)
			logs, _, stop := setup.watching(t, runlog.Options{})
			// A writer says a failure at its end, and then not again for a while: the first look's is the
			// one there is to wait for.
			require.Eventually(t, func() bool { return refusals(application.Events) > met }, testapplication.AwaitDeadline, 5*time.Millisecond,
				"%s: no look met the refusal", refused.name)
			time.Sleep(1500 * time.Millisecond) //nolint:forbidigo // the ladder's first rung meets the refusal too, and says nothing
			during := reading.sizes(t)
			restore()
			require.True(t, setup.owed(t), "%s: settled while it could not be read", refused.name)
			for name, size := range before {
				require.GreaterOrEqual(t, during[name], size, "%s: %s was cut", refused.name, name)
			}
			setup.completes(t)
			stop()
			log, err := os.ReadFile(logs.Path(setup.run))
			require.NoError(t, err)
			require.Equal(t, string(reading.expected), string(log), refused.name)
		})
	}
}

// refusals counts the looks at owed logs, and at one log, that failed.
func refusals(events *testapplication.Events) (failed int) {
	for _, event := range events.Matching("outcome", "failure") {
		if event["name"] == "run.unit_log" || event["name"] == "run.unit_log_list" {
			failed++
		}
	}
	return failed
}

// A run that ended while the record still holds its build assigned, as a server that no longer
// executes on agents leaves one, does not owe its log for ever: nobody owes the build's bytes.
func TestARunThatEndedWithItsBuildHeldCompletesItsLog(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	_, written, stop := setup.watching(t, runlog.Options{})
	stop()
	_, err := setup.application.Runs.Finish(t.Context(), setup.run, model.Errored(model.SummaryServerRestarted), model.Stages{})
	require.NoError(t, err)

	require.NoError(t, written.Settle(t.Context(), setup.run))

	require.False(t, setup.owed(t))
}

// A debt the server heard nothing of is listed at its resume, and at no time between (B1). The
// debt is of a run without units: no change of it ever asks the writer for a log, so none can
// arrive late and meet the debt. A units run's changes reach the server after their writes,
// and one of them settled the debt before the resume.
func TestAResumeListsTheOwedLogs(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true, AgentUnits: &planOf{units: 1}})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Runs.Finish(t.Context(), run, model.Errored(model.SummaryServerRestarted), model.Stages{})
	require.NoError(t, err)
	owed := func() bool {
		owed, err := logOwed(context.Background(), application, run)
		return err != nil || owed
	}
	// the server listed at its start and at the feed's first resynchronisation, and lists no more: a
	// listing's worker ends once one succeeded and none was asked for meanwhile
	awaitResynchronised(t, application, 1)
	require.Eventually(t, func() bool { return !application.Execution.Dispatcher.ListsUnitLogs() },
		testapplication.AwaitDeadline, 10*time.Millisecond, "the listings at the start")

	// a debt nothing signals: the table of the owed logs is not in the change feed
	_, err = application.Pool.Exec(t.Context(), "INSERT INTO run_unit_logs (run_id) VALUES ($1)", run)
	require.NoError(t, err)
	testwait.Never(t, func() bool { return !owed() }, noClockListing, 100*time.Millisecond)

	application.Execution.Dispatcher.Pause()
	application.Resume(t, application.Execution.Dispatcher)

	require.Eventually(t, func() bool { return !owed() }, 30*time.Second, 100*time.Millisecond)
}
