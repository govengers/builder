package service_test

import (
	"context"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// onceLet is another server that answers data once it is let.
type onceLet struct {
	data  string
	let   chan struct{}
	asked atomic.Int32
}

func (s *onceLet) LogBytes(ctx context.Context, _ uuid.UUID, _, _, _ int64) ([]byte, error) {
	s.asked.Add(1)
	select {
	case <-s.let:
		return []byte(s.data), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// standingBy is a LogService of a server with standbys whose disk is empty, over application's
// record.
func standingBy(t *testing.T, application *testapplication.Application, source service.LogSource, options *runlog.Options) (*runlog.Logs, *service.LogMender, *service.LogService) {
	t.Helper()
	options.DataDirectory = t.TempDir()
	logs, err := runlog.New(options)
	require.NoError(t, err)
	mender, err := service.NewLogMender(logs, source)
	require.NoError(t, err)
	reading, err := service.NewLogService(&service.LogServiceOptions{RunService: application.Runs, Logs: logs, Mender: mender, Registerer: prometheus.NewRegistry()})
	require.NoError(t, err)
	return logs, mender, reading
}

// splitOfTwo is a split run of two parts of a server that executes nothing.
func splitOfTwo(t *testing.T) (*testapplication.Application, uuid.UUID, []model.Run) {
	t.Helper()
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	split, parts := queuedSplit(t, application, commit)
	return application, split, parts
}

// Readers that come at once ask another server once and all get what it answered (B163).
func TestReadersOfAMissingSplitLogAskForItOnce(t *testing.T) {
	application, split, parts := splitOfTwo(t)
	for _, part := range parts {
		finishPart(t, application, part, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	}
	require.NoError(t, newMerger(t, application).Settle(t.Context(), split))
	source := &onceLet{data: logOf(t, application, split), let: make(chan struct{})}
	disk, _, reading := standingBy(t, application, source, &runlog.Options{})
	first := make(chan error, 1)
	go func() {
		reader, err := reading.Follow(context.Background(), split)
		if err == nil {
			err = reader.Close()
		}
		first <- err
	}()
	require.Eventually(t, func() bool { return source.asked.Load() == 1 }, time.Second, time.Millisecond)
	time.AfterFunc(100*time.Millisecond, func() { close(source.let) })

	reader, err := reading.Follow(t.Context(), split)

	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	require.Equal(t, source.data, readFrom(t, reader, 0))
	require.Equal(t, source.data, fileOf(t, disk.Path(split)))
	require.NoError(t, <-first)
	require.EqualValues(t, 1, source.asked.Load())
}

// A cancelled split run has no recorded length: its merge writes it from the record, and no
// other server is asked, whose older part would keep the record's beginning out (B163).
func TestACancelledSplitRunsLogIsWrittenFromTheRecord(t *testing.T) {
	application, split, _ := splitOfTwo(t)
	require.NoError(t, newMerger(t, application).Settle(t.Context(), split))
	_, err := application.Runs.Abort(t.Context(), split, "cancelled")
	require.NoError(t, err)
	source := &onceLet{data: "an older part\n", let: make(chan struct{})}
	close(source.let)
	disk, _, reading := standingBy(t, application, source, &runlog.Options{})

	reader, err := reading.Follow(t.Context(), split)

	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Zero(t, source.asked.Load())
	require.NoFileExists(t, disk.Path(split))
}

// A server that leads again writes a split run's log anew from the record, not onto an old part
// of it (B163).
func TestAMergeThatFindsItsDiskClearedWritesTheLogAnew(t *testing.T) {
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true})
	_, commit := splitProject(t, application, api.RecipePart{Name: "lint"}, api.RecipePart{Name: "test"})
	id, parts := queuedSplit(t, application, commit)
	first := newMerger(t, application)
	require.NoError(t, first.Settle(t.Context(), id))
	disk, _, _ := standingBy(t, application, nil, &runlog.Options{})
	merger := func(logs *runlog.Logs) *service.PartsService {
		mender, err := service.NewLogMender(logs, nil)
		require.NoError(t, err)
		parts, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Remote: application.Execution.Remote, Logs: logs, Emitter: application.Events, Mender: mender})
		require.NoError(t, err)
		return parts
	}
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	require.NoError(t, merger(disk).Settle(t.Context(), id))
	finishPart(t, application, parts[1], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	require.NoError(t, service.RemoveOwnLogs(t.Context(), application.Runs, newNoUnitLogs(t, application), application.Execution.Logs))
	rejoined := merger(application.Execution.Logs)
	_, err := rejoined.Recover(t.Context())
	require.NoError(t, err)
	require.NoError(t, rejoined.Settle(t.Context(), id))
	require.Contains(t, logOf(t, application, id), "ok lint")
}

// A split run that ends without its merge, on a server whose file is gone, has what its log began
// with written first: nothing else would ever write it (B163).
func TestACancelledSplitRunsLostLogBeginsAnew(t *testing.T) {
	for name, partLog := range map[string]string{"the part's log here": "kept", "the part's log gone too": "gone", "the part's log still owed": "owed"} {
		t.Run(name, func(t *testing.T) {
			application, split, parts := splitOfTwo(t)
			written, err := application.Execution.Logs.Create(parts[0].ID)
			require.NoError(t, err)
			_, err = written.Write([]byte("boom\n"))
			require.NoError(t, err)
			require.NoError(t, written.CloseDurably())
			finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictRed, ExitCode: new(1)})
			merger := newMerger(t, application)
			require.NoError(t, merger.Settle(t.Context(), split))
			before := logOf(t, application, split)
			require.Contains(t, before, "boom")
			require.NoError(t, service.RemoveOwnLogs(t.Context(), application.Runs, newNoUnitLogs(t, application), application.Execution.Logs))
			if partLog == "gone" {
				require.NoError(t, os.Remove(application.Execution.Logs.Path(parts[0].ID)))
			}
			if partLog == "owed" { // late for as long as the split run runs
				merger, err = service.NewPartsService(&service.PartsServiceOptions{
					RunService: application.Runs, Remote: application.Execution.Remote, Logs: application.Execution.Logs, Emitter: application.Events,
					LogOwed: func(run uuid.UUID) bool { return run == parts[0].ID },
				})
				require.NoError(t, err)
				written, err = application.Execution.Logs.Create(parts[0].ID)
				require.NoError(t, err)
				defer func() { require.NoError(t, written.Close()) }()
			}
			_, err = application.Runs.Abort(t.Context(), split, "cancelled")
			require.NoError(t, err)

			require.NoError(t, merger.Settle(t.Context(), split))

			if partLog != "gone" {
				require.Equal(t, before, logOf(t, application, split))
				return
			}
			require.Contains(t, logOf(t, application, split), "2 parts")
			require.Contains(t, logOf(t, application, split), "lint")
		})
	}
}

// A units run's log written anew longer than the record counted is counted before it takes its
// place: a record that stops answering then loses none of its lines, and a reader that waits gets
// all of it (B163).
func TestALongerLogWrittenAnewIsCountedBeforeItTakesItsPlace(t *testing.T) {
	setup := newRuled(t)
	setup.endBuild(t, buildOutput, "green", 0)
	setup.settle(t)
	setup.decideAndFinish(t)
	application := setup.application
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, setup.written.Settle(ctx, setup.run))
	require.Contains(t, setup.log(t), "--unit example.com/shop/b")
	_, err := application.Pool.Exec(t.Context(), "UPDATE run_unit_logs SET settled = false WHERE run_id = $1", setup.run)
	require.NoError(t, err)
	// the build's late tail arrived, so what is written anew is longer than counted
	file, err := os.OpenFile(application.Execution.Logs.PathOf(setup.build.Assignment, setup.build.Fence), os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.WriteString("a late line of the build\n")
	require.NoError(t, err)
	require.NoError(t, file.Close())
	require.NoError(t, os.Remove(application.Execution.Logs.Path(setup.run)))
	stopping, stop := context.WithCancel(t.Context())
	defer stop()
	logs, err := runlog.New(&runlog.Options{DataDirectory: application.Execution.DataDirectory, Sync: func(synced *os.File) error {
		stop() // the record answers this writer no more from here on
		return synced.Sync()
	}})
	require.NoError(t, err)
	writer, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: setup.runs, RunUnitRepository: setup.units, Logs: logs, Emitter: application.Events})
	require.NoError(t, err)
	reading, err := service.NewLogService(&service.LogServiceOptions{RunService: application.Runs, Logs: logs, Registerer: prometheus.NewRegistry()})
	require.NoError(t, err)
	reader, err := reading.Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	woken := make(chan int64, 1)
	go func() {
		size, _, err := reader.Wait(ctx, 0)
		assert.NoError(t, err)
		woken <- size
	}()

	require.Error(t, writer.Settle(stopping, setup.run))

	require.NoError(t, setup.written.Settle(ctx, setup.run))
	require.EqualValues(t, len(setup.log(t)), <-woken)
	after := setup.log(t)
	require.Contains(t, after, "a late line of the build")
	require.Contains(t, after, "--unit example.com/shop/b")
	require.True(t, strings.HasSuffix(after, "undefined: x\n"), after)
}

// An ended split run's log is ended only once what it begins with stands: the run's worker tries
// again after a failure, and a reader that finds nothing asks for that worker (B163).
func TestAnEndedSplitRunsEmptyLogIsNotEnded(t *testing.T) {
	application, split, parts := splitOfTwo(t)
	require.NoError(t, newMerger(t, application).Settle(t.Context(), split))
	require.NoError(t, os.Remove(application.Execution.Logs.Path(split)))
	var broken atomic.Bool
	broken.Store(true)
	logs, err := runlog.New(&runlog.Options{DataDirectory: application.Execution.DataDirectory, Sync: func(file *os.File) error {
		if broken.Load() {
			return os.ErrPermission
		}
		return file.Sync()
	}})
	require.NoError(t, err)
	merger, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Remote: application.Execution.Remote, Logs: logs, Emitter: application.Events})
	require.NoError(t, err)
	asked := 0
	reading, err := service.NewLogService(&service.LogServiceOptions{
		RunService: application.Runs, Logs: logs, Registerer: prometheus.NewRegistry(),
		SettleSplit: func(run uuid.UUID) {
			asked++
			if !broken.Load() {
				assert.NoError(t, merger.Settle(t.Context(), run))
			}
		},
	})
	require.NoError(t, err)
	_, err = application.Runs.Abort(t.Context(), split, "cancelled")
	require.NoError(t, err)
	require.Len(t, parts, 2)

	early, err := logs.Follow(split)
	require.NoError(t, err)
	defer func() { require.NoError(t, early.Close()) }()
	require.Error(t, merger.Settle(t.Context(), split))
	_, ended, err := early.State()
	require.NoError(t, err)
	require.False(t, ended)
	waiting, err := reading.Follow(t.Context(), split)
	require.NoError(t, err)
	defer func() { require.NoError(t, waiting.Close()) }()
	_, complete, err := waiting.State()
	require.NoError(t, err)
	require.False(t, complete)
	broken.Store(false)
	reader, err := reading.Follow(t.Context(), split)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	require.Contains(t, readFrom(t, reader, 0), "2 parts")
	require.Contains(t, readFrom(t, waiting, 0), "2 parts")
	later, err := reading.Follow(t.Context(), split)
	require.NoError(t, err)
	require.NoError(t, later.Close())
	require.Equal(t, 2, asked, "a log with bytes in it is ended as any other")
}

// A units run's log is settled only over a file that closed well (B163).
func TestAUnitsLogWhoseFileDoesNotCloseStaysOwed(t *testing.T) {
	setup := newRuled(t)
	setup.endBuild(t, "compile failed\n", "red", 1)
	setup.settle(t)
	application := setup.application
	_, err := application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
	var count int
	disk, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir(), Sync: func(file *os.File) error {
		if err := file.Sync(); err != nil {
			return err
		}
		count++
		if count == 2 {
			return file.Close()
		}
		return nil
	}})
	require.NoError(t, err)
	taken, err := disk.Copy(setup.build.Assignment, setup.build.Fence)
	require.NoError(t, err)
	_, err = taken.Append(0, []byte("compile failed\n"))
	require.NoError(t, err)
	require.NoError(t, taken.Close())
	writer, err := service.NewUnitLogService(&service.UnitLogServiceOptions{RunRepository: setup.runs, RunUnitRepository: setup.units, Logs: disk, Emitter: application.Events})
	require.NoError(t, err)
	err = writer.Settle(t.Context(), setup.run)
	require.ErrorContains(t, err, "close the log")
	require.True(t, setup.owed(t))
}

// Readers that followed an ended units run's short log both read the one that took its place
// (B163).
func TestReadersOfAShortUnitsLogReadTheOneThatTookItsPlace(t *testing.T) {
	setup := newRuled(t)
	setup.endBuild(t, "compile failed\n", "red", 1)
	setup.settle(t)
	application := setup.application
	_, err := application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
	setup.settle(t)
	require.False(t, setup.owed(t))
	whole := logOf(t, application, setup.run)
	source := &onceLet{data: whole, let: make(chan struct{})}
	close(source.let)
	disk, _, reading := standingBy(t, application, source, &runlog.Options{})
	require.NoError(t, os.MkdirAll(disk.Directory(setup.run), 0o750))
	require.NoError(t, os.WriteFile(disk.Path(setup.run), []byte(whole[:5]), 0o600))
	first, err := reading.Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, first.Close()) }()
	second, err := reading.Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, second.Close()) }()

	require.Equal(t, whole, readFrom(t, first, 0))
	require.Equal(t, whole, readFrom(t, second, 0))
	require.EqualValues(t, 1, source.asked.Load())
}

// Without standbys too no more of a units run's log is promised than its file holds (B163).
func TestAUnitsLogThatIsShorterHereIsNotPromisedBeyondItsFile(t *testing.T) {
	setup := newRuled(t)
	setup.endBuild(t, "compiling\n", "green", 0)
	setup.settle(t)
	disk, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	reading, err := service.NewLogService(&service.LogServiceOptions{RunService: setup.application.Runs, Logs: disk, Registerer: prometheus.NewRegistry()})
	require.NoError(t, err)
	reader, err := reading.Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, _, err = reader.Wait(ctx, 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// A run housekeeping takes while another server is asked for its log gets no file (B75, B163).
func TestARunPrunedWhileItsLogIsFetchedGetsNone(t *testing.T) {
	setup := newRuled(t)
	setup.endBuild(t, "compile failed\n", "red", 1)
	_, err := setup.application.Runs.Finish(t.Context(), setup.run, model.Outcome{Verdict: model.VerdictRed}, model.Stages{})
	require.NoError(t, err)
	setup.settle(t)
	source := &onceLet{data: setup.log(t), let: make(chan struct{})}
	disk, _, reading := standingBy(t, setup.application, source, &runlog.Options{})
	reader, err := reading.Follow(t.Context(), setup.run)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	done := make(chan error, 1)
	go func() { _, _, err := reader.Wait(t.Context(), 0); done <- err }()
	require.Eventually(t, func() bool { return source.asked.Load() == 1 }, time.Second, time.Millisecond)
	disk.Prune(setup.run)
	disk.Settle(setup.run)
	require.NoDirExists(t, disk.Directory(setup.run))
	close(source.let)
	require.ErrorIs(t, <-done, runlog.ErrPruned)
	require.NoFileExists(t, disk.Path(setup.run))
}

// A split run's log that cannot be written whole is not there at all, and nothing of it is
// promised to a reader (B163).
func TestAMergeThatCannotSyncItsBeginningPromisesNothing(t *testing.T) {
	application, id, parts := splitOfTwo(t)
	finishPart(t, application, parts[0], model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)})
	require.NoError(t, newMerger(t, application).Settle(t.Context(), id))
	disk, mender, reading := standingBy(t, application, nil, &runlog.Options{Sync: func(file *os.File) error {
		information, err := file.Stat()
		if err == nil && information.Size() > 0 {
			return os.ErrInvalid
		}
		return err
	}})
	merger, err := service.NewPartsService(&service.PartsServiceOptions{RunService: application.Runs, Remote: application.Execution.Remote, Logs: disk, Emitter: application.Events, Mender: mender})
	require.NoError(t, err)
	reader, err := reading.Follow(t.Context(), id)
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	require.ErrorIs(t, merger.Settle(t.Context(), id), os.ErrInvalid)
	require.NoFileExists(t, disk.Path(id))
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, _, err = reader.Wait(ctx, 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
