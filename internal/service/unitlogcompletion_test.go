package service_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
)

// journalRead follows the run's log to its end while others write it.
func journalRead(t *testing.T, application *testapplication.Application, run uuid.UUID) <-chan string {
	t.Helper()
	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	read := make(chan string, 1)
	go func() {
		defer close(read)
		defer func() { _ = reader.Close() }()
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		var log []byte
		for {
			size, complete, err := reader.Wait(ctx, int64(len(log)))
			if err != nil {
				return
			}
			chunk := make([]byte, size-int64(len(log)))
			if len(chunk) > 0 {
				if _, err := reader.ReadAt(chunk, int64(len(log))); err != nil {
					return
				}
				log = append(log, chunk...)
			}
			if complete && int64(len(log)) == size {
				read <- string(log)
				return
			}
		}
	}()
	return read
}

// Whatever fails while the run's log is written, a part refused, half written, not synced, not
// counted by the record or interrupted by a panic, the log ends as an undisturbed one, each unit
// in it once, and a reader that was there throughout read exactly it (B128).
func TestAFaultAnywhereInWritingARunsLogChangesNothingOfIt(t *testing.T) {
	t.Parallel()
	// written is the log of a run with a long build and two red units, its own id blanked
	written := func(t *testing.T, fault func(t *testing.T, setup ruled, options *runlog.Options) func() bool) string {
		setup := newRuled(t)
		setup.endBuild(t, buildOutput, "green", 0)
		setup.decideAndFinish(t)
		var options runlog.Options
		var struck func() bool
		if fault != nil {
			struck = fault(t, setup, &options)
		}
		read := journalRead(t, setup.application, setup.run)
		logs, _, stop := setup.watching(t, options)
		defer stop()
		setup.completes(t)
		log, err := os.ReadFile(logs.Path(setup.run))
		require.NoError(t, err)
		require.Equal(t, string(log), <-read, "the reader's bytes are the file's")
		if struck != nil {
			require.True(t, struck(), "the fault never happened")
		}
		return strings.ReplaceAll(string(log), setup.run.String(), "RUN")
	}
	undisturbed := written(t, nil)

	// nthCall is a fault of the nth call of one kind on the run's own log
	nthCall := func(nth int32, journal func(setup ruled) string, set func(options *runlog.Options, strikes func(*os.File) bool)) func(*testing.T, ruled, *runlog.Options) func() bool {
		return func(_ *testing.T, setup ruled, options *runlog.Options) func() bool {
			var calls atomic.Int32
			struck := &atomic.Bool{}
			set(options, func(file *os.File) bool {
				if file.Name() != journal(setup) || calls.Add(1) != nth {
					return false
				}
				struck.Store(true)
				return true
			})
			return struck.Load
		}
	}
	journal := func(setup ruled) string { return setup.application.Execution.Logs.Path(setup.run) }
	written3 := func(file *os.File, data []byte) error {
		_, _ = file.Write(data[:min(3, len(data))])
		return os.ErrPermission
	}
	writes := func(broken func(*os.File, []byte) error) func(*runlog.Options, func(*os.File) bool) {
		return func(options *runlog.Options, strikes func(*os.File) bool) {
			options.Write = func(file *os.File, data []byte) (int, error) {
				if strikes(file) {
					return 0, broken(file, data)
				}
				return file.Write(data)
			}
		}
	}
	syncs := func(broken func() error) func(*runlog.Options, func(*os.File) bool) {
		return func(options *runlog.Options, strikes func(*os.File) bool) {
			options.Sync = func(file *os.File) error {
				if strikes(file) {
					return broken()
				}
				return file.Sync()
			}
		}
	}
	// refused is a record that refuses to count the nth part
	refused := func(nth int) func(*testing.T, ruled, *runlog.Options) func() bool {
		return func(t *testing.T, setup ruled, _ *runlog.Options) func() bool {
			_, err := setup.application.Pool.Exec(t.Context(), `CREATE SEQUENCE commits;
CREATE FUNCTION refuse_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
IF nextval('commits') = `+strconv.Itoa(nth)+` THEN RAISE EXCEPTION 'refused'; END IF; RETURN NEW; END $$;
CREATE TRIGGER refuse_commit BEFORE UPDATE ON run_unit_logs FOR EACH ROW WHEN (NEW.length > OLD.length) EXECUTE FUNCTION refuse_commit()`)
			require.NoError(t, err)
			return func() bool {
				var counted int
				require.NoError(t, setup.application.Pool.QueryRow(t.Context(), "SELECT last_value FROM commits").Scan(&counted))
				return counted >= nth
			}
		}
	}
	for name, fault := range map[string]func(*testing.T, ruled, *runlog.Options) func() bool{
		"the build's write refused":   nthCall(1, journal, writes(func(*os.File, []byte) error { return os.ErrPermission })),
		"the build's write half done": nthCall(1, journal, writes(written3)),
		"the units' write half done":  nthCall(2, journal, writes(written3)),
		"the build's sync refused":    nthCall(1, journal, syncs(func() error { return os.ErrPermission })),
		"the units' sync refused":     nthCall(2, journal, syncs(func() error { return os.ErrPermission })),
		"a panic in a write":          nthCall(2, journal, writes(func(file *os.File, data []byte) error { _, _ = file.Write(data[:1]); panic("interrupted") })),
		"a panic in a sync":           nthCall(1, journal, syncs(func() error { panic("interrupted") })),
		"the build's count refused":   refused(1),
		"the units' count refused":    refused(2),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, undisturbed, written(t, fault))
		})
	}
}

// An announced prune takes nothing as written: the log stays owed until the record has the files
// gone (B75).
func TestAnAnnouncedPruneLeavesARunsLogOwed(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "broken\n", "red", 1)
	setup.decideAndFinish(t)
	logs := setup.application.Execution.Logs
	logs.Prune(setup.run)
	require.ErrorIs(t, setup.written.Settle(t.Context(), setup.run), runlog.ErrPruned)
	logs.Unprune(setup.run)
	require.True(t, setup.owed(t))
	setup.settle(t)
	require.Contains(t, setup.log(t), "broken\n")
}

// A log that is settled gets no more work, whatever became of its file.
func TestASettledRunsLogIsNotOpenedAgain(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "broken\n", "red", 1)
	setup.decideAndFinish(t)
	setup.settle(t)
	path := setup.application.Execution.Logs.Path(setup.run)
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Mkdir(path, 0o750))
	for _, run := range []uuid.UUID{setup.run, uuid.New()} {
		require.NoError(t, setup.written.Settle(t.Context(), run))
	}
}

// A commit that settles a log keeps its own time: one cut with the bound would settle the log in
// the record while its caller, which wakes the readers, is told that it did not.
func TestSettlingALogIsNotCutInItsCommit(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "broken\n", "red", 1)
	setup.decideAndFinish(t)
	setup.settle(t)
	pool := setup.application.Pool
	_, err := pool.Exec(t.Context(), "UPDATE run_unit_logs SET settled = false WHERE run_id = $1", setup.run)
	require.NoError(t, err)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	bounded, cancel := database.BoundContext(t.Context(), time.Hour)
	defer cancel()
	_, deadlined := bounded.Deadline()
	require.False(t, deadlined, "a commit would take it for its own")
	done := make(chan struct{})
	var settled bool

	held, err := boundEndsInCommit(t, pool, "run_unit_logs", func() { close(done) }, func() (err error) {
		settled, err = units.SettleLog(outOfTime{bounded, done}, setup.run)
		return err
	})

	require.NoError(t, err)
	require.True(t, settled)
	require.Equal(t, 1, held, "its bound ended in its commit")
}

// A build's log that cannot be opened is still claimed: neither its readers nor the run's log
// take it for ended while its agent may still send.
func TestABuildLogThatCannotBeOpenedIsNotComplete(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root opens a file whatever its mode")
	}
	setup, first, options := twoServers(t)
	_, err := first.Runs.Cancel(asAdmin(t, first), setup.run)
	require.NoError(t, err)
	first.Stop()
	path := first.Execution.Logs.Path(setup.build.Assignment)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte("partial"), 0o400))
	timer, armed := deadlines()
	options.Execution.AgentAfterFunc = timer
	application := testapplication.NewLeading(t, options)
	application.Events.AwaitFields(t, map[string]string{"name": "run.resync"})
	awaitTimer(t, armed, func(delay time.Duration) bool { return delay > 0 && delay <= time.Minute })
	reader, err := application.Execution.LogService.FollowBuild(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Second) // past one look of the reader
	defer cancel()
	_, _, err = reader.Wait(ctx, 7)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	require.NoError(t, os.Chmod(path, 0o600))
	agent := application.DialAgent(t, testapplication.AgentDial{Key: setup.key})
	agent.Hello(testapplication.NewHello())
	agent.SendLog(protocol.LogBytes{Assignment: setup.build.Assignment, Fence: setup.build.Fence, Offset: 7, Data: []byte("-tail")})
	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: setup.build.Assignment, Fence: setup.build.Fence, Bytes: 12})

	require.Equal(t, "partial-tail", wholeLog(t, reader))
	awaitSettled(t, application, setup.run)
	whole, err := os.ReadFile(application.Execution.Logs.Path(setup.run))
	require.NoError(t, err)
	require.Contains(t, string(whole), "partial-tail")
}

// A units run a server without agents finds after a restart ends with its queued units, so no
// reader waits for an agent that never comes.
func TestAQueuedUnitOfARunEndedByARollbackIsNotAwaited(t *testing.T) {
	t.Parallel()
	setup, first, options := twoServers(t)
	setup.endBuild(t, "built\n", "green", 0)
	var held protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &held) // a unit's, under way when the server stops
	run := awaitRun(t, first, setup.run, func(model.Run) bool { return true })
	require.NoError(t, setup.units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/q", "q")}))
	require.NoError(t, setup.agent.Connection.Close())
	first.Stop()
	options.Execution.OnAgents, options.Execution.ServerExecutes = false, true // its planning stays, as main passes it always
	application := testapplication.NewLeading(t, options)
	awaitSettled(t, application, setup.run)

	reader, err := application.Execution.LogService.FollowUnit(t.Context(), setup.run, "q", 1)

	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	require.Contains(t, wholeLog(t, reader), "was cancelled before an agent ran it")
	var summaries []string
	require.NoError(t, application.Pool.QueryRow(t.Context(), "SELECT array_agg(DISTINCT summary) FROM assignments WHERE run_id = $1 AND state = 'given_up'", setup.run).Scan(&summaries))
	require.Equal(t, []string{model.SummaryServerRestarted}, summaries, "a restart ended the run, nobody cancelled it")
	ending, err := reader.Ended(t.Context())
	require.NoError(t, err)
	require.Equal(t, model.RunStateCancelled, ending.State)
}

// A lost agent's end of a log, late, ends nothing of the log the next agent writes (B143).
func TestAnEarlierFencesEndLeavesTheNextLogOpen(t *testing.T) {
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
	retake(t, application, setup.run, assign.Assignment, nil)
	reader, err := application.Execution.LogService.FollowUnit(t.Context(), setup.run, "u1", 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	agent.Send(protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: assign.Assignment, Fence: 1})
	agent.SendLog(protocol.LogBytes{Assignment: assign.Assignment, Fence: 2, Data: []byte("next\n")})

	require.Equal(t, int64(2), reader.Generation())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	size, complete, err := reader.Wait(ctx, 0)
	require.NoError(t, err)
	require.Equal(t, int64(5), size)
	require.False(t, complete)
}

// A units run cancelled while it waited owes no log, and its reader hears so at once.
func TestACancelledQueuedUnitsRunsLogIsComplete(t *testing.T) {
	t.Parallel()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{OnAgents: true})
	_, commit := project(t, application)
	run := requestRef(t, application, commit)
	_, err := application.Pool.Exec(t.Context(), "UPDATE runs SET command = NULL, units = $2 WHERE id = $1", run, unitsDeclaration)
	require.NoError(t, err)
	reader, err := application.Execution.LogService.Follow(t.Context(), run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	_, err = application.Runs.Cancel(asAdmin(t, application), run)
	require.NoError(t, err)

	require.Empty(t, wholeLog(t, reader))
}

// A commit whose answer was lost, landed or still landing, is counted once: the writer cuts
// nothing a commit under way counts, so no line is torn or lost (B128).
func TestACommitWhoseAnswerIsLostWritesNoLineTwiceOrNotAtAll(t *testing.T) {
	t.Parallel()
	for name, inFlight := range map[string]bool{"landed": false, "still landing": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			setup := newRuled(t)
			setup.endBuild(t, "built\n", "green", 0)
			require.True(t, service.Waits(setup.written.Settle(t.Context(), setup.run)))
			counted := int64(len(setup.log(t)))
			pool := setup.application.Pool
			run := awaitRun(t, setup.application, setup.run, func(model.Run) bool { return true })
			compileRed := model.UnitDecision{Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: "x.go:1: undefined: x"}
			decided, err := model.NewRunUnit(run, "example.com/shop/first", "first").Decided(compileRed)
			require.NoError(t, err)
			require.NoError(t, setup.units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, "example.com/shop/earlier", "earlier"), decided}))
			// a look writes the line; its commit is then taken back and made one of an open transaction
			require.True(t, service.Waits(setup.written.Settle(t.Context(), setup.run)))
			length := int64(len(setup.log(t)))
			_, err = pool.Exec(t.Context(), "DELETE FROM run_unit_lines")
			require.NoError(t, err)
			_, err = pool.Exec(t.Context(), "UPDATE run_unit_logs SET length = $1", counted)
			require.NoError(t, err)
			commit, err := pool.Begin(t.Context())
			require.NoError(t, err)
			_, err = commit.Exec(t.Context(), "UPDATE run_unit_logs SET length = $1", length)
			require.NoError(t, err)
			_, err = commit.Exec(t.Context(), "INSERT INTO run_unit_lines (run_id, unit, attempt) VALUES ($1, 'example.com/shop/first', 1)", setup.run)
			require.NoError(t, err)
			if !inFlight {
				require.NoError(t, commit.Commit(t.Context()))
			}
			// another unit ends that sorts before the one whose line the commit holds
			_, err = setup.units.Move(t.Context(), setup.run, "example.com/shop/earlier", 1, func(unit model.RunUnit) (model.RunUnit, error) { return unit.Decided(compileRed) })
			require.NoError(t, err)
			_, err = pool.Exec(t.Context(), "UPDATE run_units SET decided_at = decided_at - interval '1 minute' WHERE unit = 'example.com/shop/earlier'")
			require.NoError(t, err)
			if inFlight {
				looked := make(chan error, 1)
				go func() { looked <- setup.written.Settle(context.WithoutCancel(t.Context()), setup.run) }()
				require.Eventually(t, func() bool {
					var waiting bool
					err := pool.QueryRow(context.Background(), "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')").Scan(&waiting)
					return err == nil && waiting
				}, 4*time.Second, 10*time.Millisecond)
				require.NoError(t, commit.Commit(t.Context()))
				require.True(t, service.Waits(<-looked))
			}

			require.True(t, service.Waits(setup.written.Settle(t.Context(), setup.run)))

			log := setup.log(t)
			for _, unit := range []string{"first", "earlier"} {
				require.Equal(t, 1, strings.Count(log, "[builder] FAIL example.com/shop/"+unit+" "), log)
			}
		})
	}
}

// A file lost while a commit of it is still landing keeps the lines that commit marks: nothing of
// the record is taken back (B128).
func TestAFileLostWhileACommitLandsKeepsWhatItCounts(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "built\n", "green", 0)
	require.True(t, service.Waits(setup.written.Settle(t.Context(), setup.run)))
	counted := len(setup.log(t))
	setup.decideAndFinish(t)
	pool := setup.application.Pool
	commit, err := pool.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = commit.Rollback(context.WithoutCancel(t.Context())) }()
	length := counted + 100
	_, err = commit.Exec(t.Context(), "UPDATE run_unit_logs SET length = $1", length)
	require.NoError(t, err)
	_, err = commit.Exec(t.Context(), "INSERT INTO run_unit_lines SELECT run_id, unit, attempt FROM run_units WHERE state = 'decided'")
	require.NoError(t, err)
	require.NoError(t, os.Truncate(setup.application.Execution.Logs.Path(setup.run), 3))
	looked := make(chan error, 1)
	go func() { looked <- setup.written.Settle(context.WithoutCancel(t.Context()), setup.run) }()
	awaitLockWait(t, setup.application)
	require.NoError(t, commit.Commit(t.Context()))
	require.True(t, service.Waits(<-looked))

	setup.settle(t)

	log := setup.log(t)
	require.Len(t, log, length)
	require.Contains(t, log, "bytes of this log were lost here")
	require.False(t, setup.owed(t))
}

// awaitLockWait waits until a statement of the application's database waits for a lock.
func awaitLockWait(t *testing.T, application *testapplication.Application) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting bool
		err := application.Pool.QueryRow(context.Background(), "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')").Scan(&waiting)
		return err == nil && waiting
	}, 4*time.Second, 10*time.Millisecond)
}

// A unit that runs and fails between a reader's finding it and its following is not answered as
// cancelled: the attempt, its run and its fence are one read.
func TestAUnitReadQueuedIsNotAnsweredByARunReadLater(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "", "green", 0)
	var assign protocol.Assign
	setup.agent.Read(protocol.TypeAssign, &assign)
	run := awaitRun(t, setup.application, setup.run, func(model.Run) bool { return true })
	const name = "example.com/shop/u1"
	require.NoError(t, setup.units.Insert(t.Context(), []model.RunUnit{model.NewRunUnit(run, name, "u1")}))
	logs := setup.application.Execution.LogService
	logs.OnFound(func() {
		logs.OnFound(nil)
		_, err := setup.units.Move(t.Context(), setup.run, name, 1, func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(assign.Assignment) })
		require.NoError(t, err)
		_, err = setup.application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
		require.NoError(t, err)
	})

	_, err := logs.FollowUnit(t.Context(), setup.run, "u1", 1)

	require.ErrorIs(t, err, service.ErrUnitWaits, "it was queued in a running run when it was read")
}

// A listing of the owed logs that keeps failing is a worker's like any other: one event at once,
// the next not before half a minute, and the logs are written once it succeeds.
func TestAFailingListingOfOwedLogsSaysSoOnce(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	setup.endBuild(t, "broken\n", "red", 1)
	setup.decideAndFinish(t)
	// The table's place is taken by a view that refuses each read and counts it: a sequence's
	// number stays taken when its statement fails.
	for _, statement := range []string{
		"ALTER TABLE run_unit_logs RENAME TO inaccessible",
		"CREATE SEQUENCE listings",
		"CREATE VIEW run_unit_logs AS SELECT * FROM inaccessible WHERE 1 / (nextval('listings') * 0) = 1",
	} {
		_, err := setup.application.Pool.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	listed := func() (times int64) {
		require.NoError(t, setup.application.Pool.QueryRow(t.Context(), "SELECT last_value FROM listings").Scan(&times))
		return times
	}
	_, _, stop := setup.watching(t, runlog.Options{})
	defer stop()
	events := setup.application.Events
	events.AwaitCount(t, "name", "run.unit_log_list", 1)
	// by the third listing the second has failed and said what it says
	require.Eventually(t, func() bool { return listed() >= 3 }, testapplication.AwaitDeadline, 20*time.Millisecond)
	require.Len(t, events.Matching("name", "run.unit_log_list"), 1)

	for _, statement := range []string{"DROP VIEW run_unit_logs", "ALTER TABLE inaccessible RENAME TO run_unit_logs"} {
		_, err := setup.application.Pool.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	setup.completes(t)
}

// A reader that waits for an attempt's log subscribes before it reads the record: an end that
// comes between that read and its look wakes it, not the next look by the clock.
func TestAnEndBetweenAReadersReadAndItsWaitWakesIt(t *testing.T) {
	t.Parallel()
	setup := newRuled(t)
	logs := setup.application.Execution.LogService
	var armed atomic.Bool
	var once sync.Once
	logs.OnStandingRead(func() {
		if armed.Load() { // the build ends without another byte
			once.Do(func() { setup.endBuild(t, "built\n", "green", 0) })
		}
	})
	setup.agent.SendLog(protocol.LogBytes{Assignment: setup.build.Assignment, Fence: setup.build.Fence, Data: []byte("built\n")})
	reader, err := logs.FollowBuild(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	offset, complete := int64(0), false
	for offset < int64(len("built\n")) {
		offset, complete, err = reader.Wait(t.Context(), offset)
		require.NoError(t, err)
	}
	require.False(t, complete)
	armed.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second) // below the look by the clock
	defer cancel()

	offset, complete, err = reader.Wait(ctx, offset)

	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, int64(len("built\n")), offset)
}
