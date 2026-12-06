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
	runlog.CrashAfterWindow(index, crash)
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
		"log.tail", "log", "index.json.new", // the entry, past the head into the window, then its state
		"log", "index.json.new", // where the window begins
		"log", "index.json.new", // finalized
	}, synced)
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
