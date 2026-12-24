package service_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
)

// A log that is over has the length the record holds, and without one its file's; one that is not
// over, or that somebody writes, is not named (B166).
func TestWhichLogsAreOverAndHowLong(t *testing.T) {
	t.Parallel()
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	recorded, unrecorded, written, running, again, unknown := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{recorded, unrecorded, running, again, unknown} {
		writeLog(t, logs, id, "four")
	}
	longer := uuid.New()
	writeLog(t, logs, longer, "four and more")
	writer, err := logs.Create(written)
	require.NoError(t, err)
	defer func() { require.NoError(t, writer.Close()) }()
	ends := []model.LogEnd{
		{ID: recorded, Generation: 1, Over: true, Length: new(int64(9))},
		{ID: unrecorded, Generation: 1, Over: true},
		{ID: longer, Generation: 1, Over: true, Length: new(int64(4))},
		{ID: written, Generation: 1, Over: true},
		{ID: running, Generation: 1},
		{ID: again, Generation: 2, Length: new(int64(9))},
	}
	ended, err := service.NewEndedLogs(func(context.Context, []uuid.UUID) ([]model.LogEnd, error) { return ends, nil }, logs)
	require.NoError(t, err)
	names := []string{"runs/nothing"}
	for _, id := range []uuid.UUID{recorded, unrecorded, written, running, again, unknown} {
		names = append(names, runlog.Name(id, 1))
	}
	names = append(names, runlog.Name(again, 2), runlog.Name(recorded, 2), runlog.Name(longer, 1))

	lengths, err := ended.Lengths(t.Context(), names)

	require.NoError(t, err)
	require.Equal(t, map[string]int64{
		runlog.Name(recorded, 1):   4, // short of its record and nobody's: what is here
		runlog.Name(unrecorded, 1): 4,
		runlog.Name(again, 1):      4, // the earlier attempt's
		runlog.Name(longer, 1):     4, // longer than recorded: not the record's log
	}, lengths)
}

// Many logs are asked for in pages, and a record that cannot be read names none.
func TestTheRecordIsAskedForTheLogsInPages(t *testing.T) {
	t.Parallel()
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	var pages []int
	var failure error
	ended, err := service.NewEndedLogs(func(_ context.Context, ids []uuid.UUID) ([]model.LogEnd, error) {
		pages = append(pages, len(ids))
		return nil, failure
	}, logs)
	require.NoError(t, err)
	names := make([]string, 2500)
	for index := range names {
		names[index] = runlog.Name(uuid.New(), 1)
	}

	lengths, err := ended.Lengths(t.Context(), names)
	require.NoError(t, err)
	require.Empty(t, lengths)
	require.Equal(t, []int{1000, 1000, 500}, pages)

	failure = errors.New("no record")
	_, err = ended.Lengths(t.Context(), names)
	require.ErrorIs(t, err, failure)
}

// writeLog leaves a log on disk as a writer that ended does.
func writeLog(t *testing.T, logs *runlog.Logs, id uuid.UUID, content string) {
	t.Helper()
	writer, err := logs.Create(id)
	require.NoError(t, err)
	_, err = writer.Write([]byte(content))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
}

// A sweep names a log once it is whole: one with a recorded length then is done, one without is
// named again when it grew, and a new leading period begins with nothing named.
func TestTheSweepNamesWhatBecameWhole(t *testing.T) {
	t.Parallel()
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	recorded, unrecorded := uuid.New(), uuid.New()
	arriving, err := logs.Create(recorded)
	require.NoError(t, err)
	defer func() { require.NoError(t, arriving.Close()) }()
	_, err = arriving.Write([]byte("fo"))
	require.NoError(t, err)
	writeLog(t, logs, unrecorded, "cut")
	record := func(context.Context, []uuid.UUID) ([]model.LogEnd, error) { return nil, nil }
	ended, err := service.NewEndedLogs(record, logs)
	require.NoError(t, err)

	var (
		mutex sync.Mutex
		named []string
		sizes = map[string]int64{runlog.Name(recorded, 1): 2, runlog.Name(unrecorded, 1): 3}
		asked = map[string]int{}
	)
	set := func(name string, size int64) {
		mutex.Lock()
		defer mutex.Unlock()
		sizes[name] = size
	}
	told := func() []string {
		mutex.Lock()
		defer mutex.Unlock()
		return slices.Clone(named)
	}
	sweep := ended.Sweep(service.LogSweep{
		Ended: func(context.Context, time.Duration) ([]model.LogEnd, error) {
			return []model.LogEnd{
				{ID: recorded, Generation: 1, Over: true, Length: new(int64(4))},
				{ID: unrecorded, Generation: 1, Over: true},
			}, nil
		},
		Size: func(name string) (int64, bool, error) {
			mutex.Lock()
			defer mutex.Unlock()
			asked[name]++
			return sizes[name], true, nil
		},
		Named: func(name string, size int64) {
			mutex.Lock()
			defer mutex.Unlock()
			named = append(named, fmt.Sprintf("%s %d", name, size))
		},
		Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
	})
	period := func() (stop func()) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			if err := sweep(ctx); err != nil {
				t.Error(err)
			}
		}()
		return func() { cancel(); <-done }
	}
	whole, short := runlog.Name(recorded, 1)+" 4", runlog.Name(unrecorded, 1)+" 3"

	stop := period()
	require.Eventually(t, func() bool { return len(told()) == 1 }, time.Minute, 10*time.Millisecond)
	require.Equal(t, []string{short}, told(), "a log shorter than recorded is not named")
	_, err = arriving.Write([]byte("ur"))
	require.NoError(t, err)
	set(runlog.Name(recorded, 1), 4)
	require.Eventually(t, func() bool { return len(told()) == 2 }, time.Minute, 10*time.Millisecond)
	require.Equal(t, []string{short, whole}, told())
	mutex.Lock()
	looked := asked[runlog.Name(recorded, 1)]
	mutex.Unlock()
	writeLog(t, logs, unrecorded, " more") // the file the record's look reads
	set(runlog.Name(unrecorded, 1), 8)
	require.Eventually(t, func() bool { return len(told()) == 3 }, time.Minute, 10*time.Millisecond)
	stop()
	require.Equal(t, runlog.Name(unrecorded, 1)+" 8", told()[2])
	require.Equal(t, looked, asked[runlog.Name(recorded, 1)], "a log named at its recorded length is not looked at again")

	stop = period()
	require.Eventually(t, func() bool { return len(told()) == 5 }, time.Minute, 10*time.Millisecond)
	stop()
}

// Only the first look of a leading period reads the whole window: a later one reads what ended
// since, and what is not done yet is looked at without the record (B166).
func TestTheSweepReadsTheWholeWindowOnce(t *testing.T) {
	t.Parallel()
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
	require.NoError(t, err)
	late := uuid.New()
	ended, err := service.NewEndedLogs(func(context.Context, []uuid.UUID) ([]model.LogEnd, error) { return nil, nil }, logs)
	require.NoError(t, err)
	var (
		mutex  sync.Mutex
		asked  []time.Duration
		sizes  int
		named  []string
		length = int64(4)
	)
	sweep := ended.Sweep(service.LogSweep{
		Ended: func(_ context.Context, within time.Duration) ([]model.LogEnd, error) {
			mutex.Lock()
			defer mutex.Unlock()
			asked = append(asked, within)
			if len(asked) == 1 {
				return []model.LogEnd{{ID: late, Generation: 1, Over: true, Length: &length}}, nil
			}
			return nil, nil
		},
		Size: func(string) (int64, bool, error) {
			mutex.Lock()
			defer mutex.Unlock()
			sizes++
			if sizes < 2 {
				return 0, false, nil // not here yet
			}
			return 4, true, nil
		},
		Named: func(name string, _ int64) {
			mutex.Lock()
			defer mutex.Unlock()
			named = append(named, name)
		},
		Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
	})
	writeLog(t, logs, late, "four")
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- sweep(ctx) }()

	require.Eventually(t, func() bool {
		mutex.Lock()
		defer mutex.Unlock()
		return len(asked) >= 3 && len(named) == 1
	}, time.Minute, 10*time.Millisecond)
	cancel()
	require.NoError(t, <-done)

	require.Equal(t, []string{runlog.Name(late, 1)}, named, "named by a look the record no longer answered it in")
	require.Greater(t, asked[0], 10*time.Minute)
	for _, within := range asked[1:] {
		require.Less(t, within, 2*time.Minute)
	}
}

// A units run is over once the server owes it nothing, which may be long behind its end, when no
// look reads that end any more: the sweep asks for it by its id until then (B166).
func TestTheSweepNamesAUnitsRunSettledLongAfterItsEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir()})
		require.NoError(t, err)
		run := uuid.New()
		writeLog(t, logs, run, "four")
		settled := time.Now().Add(5 * time.Minute)
		end := func() model.LogEnd {
			return model.LogEnd{ID: run, Generation: 1, Over: !time.Now().Before(settled)}
		}
		ended, err := service.NewEndedLogs(func(context.Context, []uuid.UUID) ([]model.LogEnd, error) {
			return []model.LogEnd{end()}, nil
		}, logs)
		require.NoError(t, err)
		looks := 0
		var (
			mutex sync.Mutex
			named []string
		)
		namedSoFar := func() []string {
			synctest.Wait()
			mutex.Lock()
			defer mutex.Unlock()
			return slices.Clone(named)
		}
		sweep := ended.Sweep(service.LogSweep{
			Ended: func(context.Context, time.Duration) ([]model.LogEnd, error) {
				looks++
				if looks == 1 {
					return []model.LogEnd{end()}, nil
				}
				return nil, nil
			},
			Size: func(string) (int64, bool, error) { return 4, true, nil },
			Named: func(name string, _ int64) {
				mutex.Lock()
				defer mutex.Unlock()
				named = append(named, name)
			},
			Emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- sweep(ctx) }()

		time.Sleep(4 * time.Minute)
		require.Empty(t, namedSoFar(), "not over yet")
		time.Sleep(2 * time.Minute)
		require.Equal(t, []string{runlog.Name(run, 1)}, namedSoFar())
		cancel()
		require.NoError(t, <-done)
	})
}
