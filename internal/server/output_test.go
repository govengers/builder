package server_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/server"
)

// heldWriter takes nothing until it is released, then keeps what it is given.
type heldWriter struct {
	released chan struct{}
	began    chan struct{} // one signal per write begun
	mutex    sync.Mutex
	taken    bytes.Buffer
}

func newHeldWriter() *heldWriter {
	return &heldWriter{released: make(chan struct{}), began: make(chan struct{}, 1)}
}

func (w *heldWriter) Write(line []byte) (int, error) {
	select {
	case w.began <- struct{}{}:
	default:
	}
	<-w.released
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.taken.Write(line)
}

func (w *heldWriter) lines() []string {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return strings.Split(strings.TrimSuffix(w.taken.String(), "\n"), "\n")
}

func newOutput(t *testing.T, writer io.Writer, maximum int, wait time.Duration) (*server.QueuedOutput, *prometheus.Registry) {
	t.Helper()
	registry := prometheus.NewRegistry()
	output, err := server.NewQueuedOutput(&server.QueuedOutputOptions{Writer: writer, Registerer: registry, MaximumBytes: maximum, FlushWait: wait})
	require.NoError(t, err)
	return output, registry
}

func droppedLines(t *testing.T, registry *prometheus.Registry, count int) {
	t.Helper()
	require.NoError(t, comparedDroppedLines(registry, count))
}

// comparedDroppedLines is nil once the registry has counted count dropped lines.
func comparedDroppedLines(registry *prometheus.Registry, count int) error {
	return testutil.GatherAndCompare(registry, strings.NewReader(fmt.Sprintf(
		"# HELP builder_output_dropped_lines_total Lines of the server's output dropped because standard error did not take them and the queue was full.\n"+
			"# TYPE builder_output_dropped_lines_total counter\nbuilder_output_dropped_lines_total %d\n", count)))
}

// A writer that never returns holds up no emitter; what does not fit is counted, and Close gives up.
func TestAQueuedOutputNeverBlocks(t *testing.T) {
	t.Parallel()
	writer := newHeldWriter()
	t.Cleanup(func() { close(writer.released) })
	output, registry := newOutput(t, writer, 100, 50*time.Millisecond) // room for one short line
	_, err := output.Write([]byte("123456789\n"))
	require.NoError(t, err)
	<-writer.began // the line in flight counts against the bound
	emitter := wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: server.NewRefusalLevels(output)})

	for range 1000 {
		we := wideevent.Begin(emitter, "a.thing")
		we.String("a.text", strings.Repeat("x", 100))
		we.Emit()
	}

	droppedLines(t, registry, 1000)
	require.ErrorContains(t, output.Close(), "not written within 50ms")
}

// The lines go out in order and whole, as they were when written; where lines are missing, one
// event says how many and since when.
func TestAQueuedOutputKeepsOrderAndTellsOfTheGap(t *testing.T) {
	t.Parallel()
	writer := newHeldWriter()
	output, registry := newOutput(t, writer, 6+7+2+3*64, time.Minute)
	before := time.Now()
	line := []byte("first\n")
	_, err := output.Write(line)
	require.NoError(t, err)
	copy(line, "other\n") // the caller's to use again
	<-writer.began
	for _, next := range []string{"second\n", "no room\n", "3\n", "no room either\n"} {
		written, err := output.Write([]byte(next))
		require.NoError(t, err)
		require.Equal(t, len(next), written)
	}

	close(writer.released)
	require.NoError(t, output.Close())

	lines := writer.lines()
	require.Len(t, lines, 4)
	require.Equal(t, []string{"first", "second"}, lines[:2])
	require.Equal(t, "3", lines[3])
	var told struct {
		Name, Level string
		Output      struct {
			Lines int       `json:"dropped_lines"`
			Since time.Time `json:"dropped_since"`
		}
	}
	require.NoError(t, json.Unmarshal([]byte(lines[2]), &told))
	require.Equal(t, "output.dropped", told.Name)
	require.Equal(t, "error", told.Level)
	require.Equal(t, 2, told.Output.Lines)
	require.False(t, told.Output.Since.Before(before.Truncate(time.Second)))
	droppedLines(t, registry, 2)
}

// The bound is of the memory: a line costs its bytes and 64 beside them, however short it is.
func TestAQueuedOutputChargesEveryLine(t *testing.T) {
	t.Parallel()
	for _, length := range []int{2, 40} {
		writer := newHeldWriter()
		output, registry := newOutput(t, writer, 10*(length+64), time.Minute)
		line := []byte(strings.Repeat("x", length-1) + "\n")

		for range 100 {
			_, err := output.Write(line)
			require.NoError(t, err)
		}

		droppedLines(t, registry, 90)
		close(writer.released)
		require.NoError(t, output.Close())
	}
}

// Dropped are the lines of a write, not the write.
func TestAQueuedOutputCountsTheLinesItDrops(t *testing.T) {
	t.Parallel()
	writer := newHeldWriter()
	close(writer.released)
	output, registry := newOutput(t, writer, 10, time.Minute)

	_, err := output.Write([]byte("b\nc\nd\n"))
	require.NoError(t, err)
	require.NoError(t, output.Close())

	droppedLines(t, registry, 3)
	require.Contains(t, writer.lines()[0], `"dropped_lines":3`)
}

// failingWriter takes half of what its first writes give it and fails them.
type failingWriter struct {
	mutex    sync.Mutex
	failures int
	taken    bytes.Buffer
}

func (w *failingWriter) Write(line []byte) (int, error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if w.failures > 0 {
		w.failures--
		written, _ := w.taken.Write(line[:len(line)/2])
		return written, io.ErrShortWrite
	}
	return w.taken.Write(line)
}

// A line whose write failed counts as dropped, the next starts its own, and the telling of the gap
// stays due until it is written.
func TestAFailedWriteIsADroppedLineToldOnceItCanBe(t *testing.T) {
	t.Parallel()
	writer := &failingWriter{failures: 1}
	output, registry := newOutput(t, writer, 0, time.Minute)
	write := func(line string) {
		_, err := output.Write([]byte(line))
		require.NoError(t, err)
	}
	has := func(text string) func() bool {
		return func() bool {
			writer.mutex.Lock()
			defer writer.mutex.Unlock()
			return strings.Contains(writer.taken.String(), text)
		}
	}
	write("abcdefgh\n")
	require.Eventually(t, has("abcd"), 10*time.Second, time.Millisecond)
	writer.mutex.Lock()
	require.Equal(t, "abcd", writer.taken.String())
	writer.mutex.Unlock()
	// the line is counted once its write has returned, which the writer holding its half does not say
	require.Eventually(t, func() bool { return comparedDroppedLines(registry, 1) == nil }, time.Minute, time.Millisecond)

	write("next\n")
	require.Eventually(t, has(`"dropped_lines":1`), 10*time.Second, time.Millisecond)
	require.True(t, has("abcd\nnext\n{")())
	require.NoError(t, output.Close())
}

func TestAGapIsToldThoughItsTellingFails(t *testing.T) {
	t.Parallel()
	// the line fails, the next goes out, then the telling after it fails (its two halves of a write:
	// the line end that closes it goes out before the next try)
	writer := &tellingFails{}
	output, registry := newOutput(t, writer, 0, time.Minute)
	for _, line := range []string{"lost\n", "second\n", "third\n"} {
		_, err := output.Write([]byte(line))
		require.NoError(t, err)
	}

	require.NoError(t, output.Close())

	lines := strings.Split(strings.TrimSuffix(writer.taken.String(), "\n"), "\n")
	require.Equal(t, []string{"second", "third"}, lines[:2])
	require.Len(t, lines, 3)
	require.Contains(t, lines[2], `"dropped_lines":1`)
	droppedLines(t, registry, 1)
}

// tellingFails refuses its first write and the first telling of a gap.
type tellingFails struct {
	writes, tellings int
	taken            bytes.Buffer
}

func (w *tellingFails) Write(line []byte) (int, error) {
	w.writes++
	if w.writes == 1 {
		return 0, io.ErrClosedPipe
	}
	if bytes.Contains(line, []byte("output.dropped")) {
		if w.tellings++; w.tellings == 1 {
			return 0, io.ErrClosedPipe
		}
	}
	return w.taken.Write(line)
}
