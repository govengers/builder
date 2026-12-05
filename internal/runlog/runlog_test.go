package runlog_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/runlog"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func newLogs(t *testing.T, head, tail int) *runlog.Logs {
	t.Helper()
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir(), Head: head, Tail: tail})
	require.NoError(t, err)
	return logs
}

// readAll follows the log from offset until it is complete, as the log stream does.
func readAll(t *testing.T, follower *runlog.Follower, offset int64) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var read bytes.Buffer
	for {
		size, complete, err := follower.Wait(ctx, offset)
		require.NoError(t, err)
		if size > offset {
			chunk := make([]byte, size-offset)
			count, err := follower.ReadAt(chunk, offset)
			require.NoError(t, err)
			read.Write(chunk[:count])
			offset += int64(count)
			continue
		}
		if complete {
			return read.String()
		}
	}
}

func TestAShortLogIsLiveAndComplete(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	before, err := logs.Follow(run)
	require.NoError(t, err)
	defer before.Close()

	writer, err := logs.Create(run)
	require.NoError(t, err)
	_, err = io.WriteString(writer, "first line\n")
	require.NoError(t, err)
	size, complete, err := before.Wait(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, int64(len("first line\n")), size, "a byte of a short log is visible at once")
	require.False(t, complete)

	_, err = io.WriteString(writer, "second line\n")
	require.NoError(t, err)
	logs.End(run)
	stopped, stop := context.WithCancel(t.Context())
	stop()
	_, complete, err = before.Wait(stopped, int64(len("first line\nsecond line\n")))
	require.ErrorIs(t, err, context.Canceled, "an ended run's log is complete only once its writer closed")
	require.False(t, complete)
	require.NoError(t, writer.Close())
	require.NoError(t, writer.Close(), "closing twice is harmless")
	_, err = writer.Write([]byte("late"))
	require.ErrorIs(t, err, runlog.ErrClosed)

	require.Equal(t, "first line\nsecond line\n", readAll(t, before, 0))
	require.Equal(t, "line\n", readAll(t, before, int64(len("first line\nsecond "))), "a reader resumes at its offset")

	after, err := logs.Follow(run)
	require.NoError(t, err)
	defer after.Close()
	logs.End(run)
	require.Equal(t, "first line\nsecond line\n", readAll(t, after, 0), "a reader after the run reads the file")
}

func TestALongLogKeepsItsHeadAndTailWithTheCutBetween(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 10, 20)
	run := uuid.New()
	writer, err := logs.Create(run)
	require.NoError(t, err)
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer follower.Close()

	text := strings.Repeat("0123456789", 10)
	for index := range len(text) / 7 {
		_, err := io.WriteString(writer, text[index*7:index*7+7])
		require.NoError(t, err)
	}
	_, err = io.WriteString(writer, text[98:])
	require.NoError(t, err)
	size, _, err := follower.Wait(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, int64(10), size, "only the head is written while the run goes on")

	require.NoError(t, writer.Close())
	logs.End(run)
	content := readAll(t, follower, 0)
	require.True(t, strings.HasPrefix(content, "0123456789\n[builder] 70 bytes of the log were cut here"), content)
	require.True(t, strings.HasSuffix(content, "\n"+text[80:]), content)
	stored, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Equal(t, content, string(stored))
}

func TestAWriteLargerThanTheWindowKeepsItsEnd(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 4, 8)
	run := uuid.New()
	writer, err := logs.Create(run)
	require.NoError(t, err)
	_, err = io.WriteString(writer, "headABCDEFGHIJKLMNOPQRSTUVWXYZ")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	stored, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(string(stored), "head\n[builder] 18 bytes"), string(stored))
	require.True(t, strings.HasSuffix(string(stored), "\nSTUVWXYZ"), string(stored))
}

func TestAWaitEndsWithItsContextAndARunWithoutLogEndsEmpty(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer follower.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err = follower.Wait(ctx, 0)
	require.ErrorIs(t, err, context.Canceled)

	logs.End(run)
	size, complete, err := follower.Wait(t.Context(), 0)
	require.NoError(t, err)
	require.True(t, complete, "a run cancelled before it ran ends with an empty log")
	require.Zero(t, size)
	logs.End(uuid.New()) // a run nobody follows
}

func TestNewNeedsAnAbsoluteDirectory(t *testing.T) {
	t.Parallel()
	_, err := runlog.New(&runlog.Options{DataDirectory: "relative"})
	require.Error(t, err)
}

// A log is live for its first fifteen mebibytes and keeps the last one (B71).
func TestTheDefaultLogIsLiveForFifteenMebibytesAndKeepsTheLast(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	writer, err := logs.Create(run)
	require.NoError(t, err)
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer follower.Close()

	_, err = writer.Write(bytes.Repeat([]byte("a"), runlog.HeadBytes))
	require.NoError(t, err)
	size, _, err := follower.Wait(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, int64(runlog.HeadBytes), size, "fifteen mebibytes are live")
	_, err = writer.Write(bytes.Repeat([]byte("b"), 3<<20))
	require.NoError(t, err)
	_, err = io.WriteString(writer, "FAIL: the reason\n")
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	stored, err := os.ReadFile(logs.Path(run))
	require.NoError(t, err)
	require.Less(t, len(stored), runlog.HeadBytes+runlog.TailBytes+200)
	require.Contains(t, string(stored[runlog.HeadBytes:runlog.HeadBytes+100]), "bytes of the log were cut here")
	require.True(t, strings.HasSuffix(string(stored), "bbbFAIL: the reason\n"), "the last mebibyte, with the failure, stays")
}

func TestAPruneEndsTheFollowersOfALogAndTurnsNewOnesAway(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	writer, err := logs.Create(run)
	require.NoError(t, err)
	_, err = writer.Write([]byte("line\n"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	waiting := make(chan error, 1)
	go func() {
		_, _, err := follower.Wait(t.Context(), 5) // all read; it waits for more or the end
		waiting <- err
	}()

	logs.Prune(run)

	require.ErrorIs(t, <-waiting, runlog.ErrPruned, "a follower already open ends (B75)")
	require.True(t, follower.Pruned())
	_, err = logs.Follow(run)
	require.ErrorIs(t, err, runlog.ErrPruned, "no new follower while one is ending")
	require.NoError(t, follower.Close())
	logs.Prune(uuid.New()) // a log without followers: nothing to end
}

func TestTheEndOfALogIsAdmittedOnlyBeforeItsPrune(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer func() { _ = follower.Close() }()
	require.True(t, follower.AdmitEnd())
	logs.Prune(run)
	require.False(t, follower.AdmitEnd(), "after the prune the follower gets 1008, never the end frame")
}

func TestALogHasOneWriterAtATime(t *testing.T) {
	t.Parallel()
	logs := newLogs(t, 0, 0)
	run := uuid.New()
	first, err := logs.Create(run)
	require.NoError(t, err)
	_, err = logs.Create(run)
	require.ErrorIs(t, err, runlog.ErrWriting, "a second live writer is refused, never sharing the entry")
	_, err = io.WriteString(first, "the first writer goes on\n")
	require.NoError(t, err)
	require.NoError(t, first.Close())

	second, err := logs.Create(run)
	require.NoError(t, err, "after the first closed, a later attempt appends")
	_, err = io.WriteString(second, "a later attempt\n")
	require.NoError(t, err)
	require.NoError(t, second.Close())
	follower, err := logs.Follow(run)
	require.NoError(t, err)
	defer follower.Close()
	logs.End(run)
	require.Equal(t, "the first writer goes on\na later attempt\n", readAll(t, follower, 0))
}

// A durable close syncs the file once, after the head, the cut line and the tail are written and
// before it closes; a plain close never syncs (B89).
func TestADurableCloseSyncsTheWholeLog(t *testing.T) {
	t.Parallel()
	var synced []int64
	logs, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir(), Head: 10, Tail: 5, Sync: func(file *os.File) error {
		information, err := file.Stat()
		require.NoError(t, err)
		synced = append(synced, information.Size())
		return file.Sync()
	}})
	require.NoError(t, err)
	durable, err := logs.Create(uuid.New())
	require.NoError(t, err)
	_, err = durable.Write([]byte(strings.Repeat("h", 10) + strings.Repeat("x", 20) + "tail!"))
	require.NoError(t, err)
	require.NoError(t, durable.CloseDurably())
	require.Equal(t, []int64{durable.Size()}, synced, "one sync, of the whole log: head, cut line and tail")
	require.Greater(t, durable.Size(), int64(15), "the cut line is in it")

	plain, err := logs.Create(uuid.New())
	require.NoError(t, err)
	_, err = plain.Write([]byte("plain"))
	require.NoError(t, err)
	require.NoError(t, plain.Close())
	require.Len(t, synced, 1, "a plain close does not sync")

	failing, err := runlog.New(&runlog.Options{DataDirectory: t.TempDir(), Sync: func(*os.File) error { return errors.New("fsync failed") }})
	require.NoError(t, err)
	writer, err := failing.Create(uuid.New())
	require.NoError(t, err)
	require.ErrorContains(t, writer.CloseDurably(), "fsync failed")
}
