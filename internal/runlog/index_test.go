package runlog_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runlog"
)

// The index is bound as one log (B71, B128): the build's log and the entries go into the file
// while it is under the head, the rest into the window of its last bytes, which Finalize writes
// after the line that says how much was cut.
func TestAnIndexIsBoundAsOneLog(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 10, 5)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.AppendBuild(0, []byte("0123456789")))
	require.NoError(t, index.AppendEntry([]byte("abcdefghijk"), "unit-1"))
	require.NoError(t, index.Finalize())

	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "0123456789\n[builder] 6 bytes of the log were cut here; it keeps the first and the last bytes (design B71)\nghijk", string(log))
	require.NoFileExists(t, filepath.Join(logs.Directory(run), "log.tail"), "the window is in the log")
}

// An index opened again after its writer went (a leader's restart) goes on where its state says:
// the build's bytes it has are skipped, a part after them is a gap, the last entry's cursor and the
// window past the head are kept, and Finalize cuts by everything that went past the head.
func TestAnIndexGoesOnAfterARestart(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 8, 4)
	run := uuid.New()
	first, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, first.AppendBuild(0, []byte("build")))
	require.NoError(t, first.Close())

	second, err := logs.Index(run)
	require.NoError(t, err)
	require.Equal(t, int64(5), second.BuildBytes())
	require.NoError(t, second.AppendBuild(2, []byte("ild-log")), "a resent part: its known bytes are skipped")
	require.ErrorIs(t, second.AppendBuild(20, []byte("x")), runlog.ErrGap)
	require.NoError(t, second.AppendEntry([]byte("[a 1]"), "a/1"))
	require.NoError(t, second.Close())

	third, err := logs.Index(run)
	require.NoError(t, err)
	require.Equal(t, "a/1", third.Cursor())
	require.Equal(t, int64(9), third.BuildBytes())
	require.NoError(t, third.AppendEntry([]byte("[b 1]"), "b/1"))
	require.NoError(t, third.Finalize())

	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	// "build-log[a 1][b 1]": 8 in the head, 11 past it, the last 4 kept, 7 cut
	require.True(t, strings.HasPrefix(string(log), "build-lo\n[builder] 7 bytes of the log were cut here"), string(log))
	require.True(t, strings.HasSuffix(string(log), "[b 1]"[1:]), string(log))
}

// The window past the head stays bound on disk however much goes past it: it is compacted to its
// last bytes, and the cut counts everything else.
func TestAnIndexsWindowStaysBoundOnDisk(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 2, 4)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	var all strings.Builder
	for entry := range 100 {
		line := string(rune('a'+entry%26)) + "-entry\n"
		all.WriteString(line)
		require.NoError(t, index.AppendEntry([]byte(line), line))
		information, err := os.Stat(filepath.Join(logs.Directory(run), "log.tail"))
		if err == nil {
			require.LessOrEqual(t, information.Size(), int64(2*4+len(line)), "compacted once over twice the window")
		}
	}
	require.NoError(t, index.Finalize())
	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	written := all.String()
	require.True(t, strings.HasSuffix(string(log), written[len(written)-4:]), "the last bytes")
	require.Contains(t, string(log), "] "+itoa(len(written)-2-4)+" bytes of the log were cut here")
}

// A finalized index takes nothing more, opened again too, and Finalize does nothing twice.
func TestAFinalizedIndexTakesNothingMore(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 100, 10)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.AppendEntry([]byte("only"), "only"))
	require.NoError(t, index.Finalize())
	require.ErrorIs(t, index.AppendEntry([]byte("late"), "late"), runlog.ErrClosed)

	again, err := logs.Index(run)
	require.NoError(t, err)
	require.ErrorIs(t, again.AppendEntry([]byte("late"), "late"), runlog.ErrClosed)
	require.NoError(t, again.Finalize())
	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "only", string(log))
}

// A follower of a units run's log sees the index grow, the build's log first.
func TestAFollowerSeesTheIndexGrow(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 100, 10)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()
	require.NoError(t, index.AppendBuild(0, []byte("compiling\n")))
	size, _, err := follower.Wait(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, int64(len("compiling\n")), size)
	require.NoError(t, index.AppendEntry([]byte("ok  example.com/m/a 1.2s\n"), "a/1"))
	const want = "compiling\nok  example.com/m/a 1.2s\n"
	size, _, err = follower.Wait(t.Context(), size)
	require.NoError(t, err)
	require.Equal(t, int64(len(want)), size, "the entry woke the follower")
	read := make([]byte, size)
	count, err := follower.ReadAt(read, 0)
	require.NoError(t, err)
	require.Equal(t, want, string(read[:count]))
	require.NoError(t, index.Finalize())
	logs.End(run)
	require.Equal(t, want, readAll(t, follower, 0), "complete once the run ended")
}

// A Finalize cut off after it appended the window and before it noted the index finalized (a
// crash) completes on the next Finalize without writing the window again: the log holds the cut line
// and the window once, within B71's bound.
func TestAFinalizeCutOffAfterItsWindowWritesItOnce(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 4, 3)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.AppendEntry([]byte("headtail-bytes"), "a/1"))
	crash := errors.New("the leader crashed")
	runlog.CrashAt(index, "written", crash)
	require.ErrorIs(t, index.Finalize(), crash)
	require.NoError(t, index.Close()) // the process ends

	again, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, again.Finalize())
	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "head\n[builder] 7 bytes of the log were cut here; it keeps the first and the last bytes (design B71)\ntes", string(log))
}

// The bytes a state counts are synced before the state is written, the state by a synced file
// renamed into place: a machine's crash never leaves a state that counts bytes the log lost.
func TestAnIndexSyncsTheBytesItsStateCounts(t *testing.T) {
	t.Parallel()
	var mutex sync.Mutex
	var synced []string
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir(), Head: 4, Tail: 3, Sync: func(file *os.File) error {
		mutex.Lock()
		defer mutex.Unlock()
		synced = append(synced, filepath.Base(file.Name()))
		return file.Sync()
	}})
	require.NoError(t, err)
	index, err := logs.Index(uuid.New())
	require.NoError(t, err)
	require.NoError(t, index.AppendBuild(0, []byte("ab")))
	require.NoError(t, index.AppendEntry([]byte("cdefg"), "a/1"))
	require.NoError(t, index.Finalize())
	mutex.Lock()
	defer mutex.Unlock()
	require.Equal(t, []string{
		"log", "index.json.new", // the build's part, then its state
		"log", "index.json.new", // entries begin: noted before the first entry's bytes
		"log.tail", "log", "index.json.new", // the entry, past the head into the window, then its state
		"log", "index.json.new", // where the window begins
		"log", "index.json.new", // finalized
	}, synced)
}

// A build part whose bytes went in and whose state did not (a crash) is not repeated when it is sent
// again: the reopened index counts the bytes past its state as the build's while no entry was
// written, in the log and in its window alike (B128).
func TestABuildPartCutOffBeforeItsStateIsNotRepeated(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 8, 100)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.AppendBuild(0, []byte("first ")))
	crash := errors.New("the leader crashed")
	runlog.CrashAt(index, "build", crash)
	require.ErrorIs(t, index.AppendBuild(6, []byte("second ")), crash) // "se" into the log, "cond " past the head
	require.NoError(t, index.Close())

	again, err := logs.Index(run)
	require.NoError(t, err)
	require.Equal(t, int64(len("first second ")), again.BuildBytes())
	require.NoError(t, again.AppendBuild(6, []byte("second third")))
	require.NoError(t, again.Finalize())
	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "first second third", string(log))
}

// The build's log comes before every entry: a part of it after the first entry is refused.
func TestABuildPartAfterAnEntryIsRefused(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 100, 10)
	index, err := logs.Index(uuid.New())
	require.NoError(t, err)
	require.NoError(t, index.AppendBuild(0, []byte("build ")))
	require.NoError(t, index.AppendEntry([]byte("ok  example.com/m/a\n"), "a/1"))
	require.ErrorIs(t, index.AppendBuild(6, []byte("late")), runlog.ErrEntriesBegun)
	require.NoError(t, index.Finalize())
}

// A Finalize cut off after it noted where its window begins and before it appended anything writes
// the window on the next Finalize: the window is never lost, so the index is noted finalized only
// once the window is in.
func TestAFinalizeCutOffBeforeItsWindowStillWritesIt(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 4, 3)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.AppendEntry([]byte("headtail-bytes"), "a/1"))
	crash := errors.New("the leader crashed")
	runlog.CrashAt(index, "window", crash)
	require.ErrorIs(t, index.Finalize(), crash)
	require.NoError(t, index.Close())

	again, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, again.Finalize())
	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "head\n[builder] 7 bytes of the log were cut here; it keeps the first and the last bytes (design B71)\ntes", string(log))
}

// A finalized index opened again removes a log.tail left behind (a crash after the finalized mark,
// before the removal).
func TestAFinalizedIndexRemovesALeftoverWindow(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 100, 10)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.Finalize())
	leftover := filepath.Join(logs.Directory(run), "log.tail")
	require.NoError(t, os.WriteFile(leftover, []byte("old"), 0o600))
	again, err := logs.Index(run)
	require.NoError(t, err)
	require.NoFileExists(t, leftover)
	require.NoError(t, again.Close())
}

// A crash after the first entry's bytes and before their state counts them as an entry's, not the
// build's: the mark that entries began is out before them, so a build part sent again is refused
// rather than skipped into the entry's bytes.
func TestAnEntryCutOffBeforeItsStateIsNoBuildBytes(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 100, 10)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.AppendBuild(0, []byte("build ")))
	runlog.CrashAt(index, "entry", errors.New("the leader crashed"))
	require.Error(t, index.AppendEntry([]byte("ok  example.com/m/a\n"), "a/1"))
	require.NoError(t, index.Close())

	again, err := logs.Index(run)
	require.NoError(t, err)
	require.Equal(t, int64(len("build ")), again.BuildBytes(), "the entry's bytes are not the build's")
	require.ErrorIs(t, again.AppendBuild(6, []byte("late")), runlog.ErrEntriesBegun)
	require.NoError(t, again.Finalize())
}

// Nothing is appended once Finalize noted where its window begins: an entry after a crash inside
// Finalize would land between the log and its window.
func TestNothingIsAppendedOnceFinalizeBegan(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 4, 3)
	run := uuid.New()
	index, err := logs.Index(run)
	require.NoError(t, err)
	require.NoError(t, index.AppendEntry([]byte("headtail-bytes"), "a/1"))
	runlog.CrashAt(index, "written", errors.New("the leader crashed"))
	require.Error(t, index.Finalize())
	require.NoError(t, index.Close())

	again, err := logs.Index(run)
	require.NoError(t, err)
	require.ErrorIs(t, again.AppendEntry([]byte("[b 1]"), "b/1"), runlog.ErrClosed)
	require.ErrorIs(t, again.AppendBuild(0, []byte("x")), runlog.ErrClosed)
	require.NoError(t, again.Finalize())
	log, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, "head\n[builder] 7 bytes of the log were cut here; it keeps the first and the last bytes (design B71)\ntes", string(log))
}

// BenchmarkAnIndexEntry is one unit's entry: its bytes, the log's and the state's syncs (B128).
func BenchmarkAnIndexEntry(b *testing.B) {
	logs, err := runlog.New(&runlog.Options{DataDirectory: b.TempDir()})
	require.NoError(b, err)
	index, err := logs.Index(uuid.New())
	require.NoError(b, err)
	entry := []byte("ok  example.com/m/a 1.234s\n")
	b.ResetTimer()
	for iteration := range b.N {
		require.NoError(b, index.AppendEntry(entry, itoa(iteration)))
	}
	b.StopTimer()
	require.NoError(b, index.Finalize())
}

func itoa(value int) string {
	digits := []byte{}
	for {
		digits = append([]byte{byte('0' + value%10)}, digits...)
		value /= 10
		if value == 0 {
			return string(digits)
		}
	}
}
