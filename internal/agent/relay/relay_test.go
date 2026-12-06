package relay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/relay"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/runlog"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// sender is a socket that keeps what it was sent, delivering only its generation.
type sender struct {
	mutex      sync.Mutex
	generation int64
	logs       []protocol.LogBytes
	ends       []protocol.LogEnd
}

func (s *sender) Send(generation int64, frame any) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if generation != s.generation {
		return socket.ErrOtherGeneration
	}
	s.ends = append(s.ends, frame.(protocol.LogEnd))
	return nil
}

func (s *sender) SendBinary(generation int64, data []byte) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if generation != s.generation {
		return socket.ErrOtherGeneration
	}
	decoded, err := protocol.DecodeLog(data)
	if err != nil {
		return err
	}
	decoded.Data = bytes.Clone(decoded.Data)
	s.logs = append(s.logs, decoded)
	return nil
}

func (s *sender) deliver(generation int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.generation = generation
}

// copied is what the leader's copy would hold from offset, applying the frames in order, and the
// logEnds it was sent.
func (s *sender) copied(from int64) ([]byte, []protocol.LogEnd) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	var held []byte
	for _, frame := range s.logs {
		if frame.Offset == from+int64(len(held)) {
			held = append(held, frame.Data...)
		}
	}
	return held, append([]protocol.LogEnd(nil), s.ends...)
}

// fixture is a relay over a data directory's logs.
type fixture struct {
	logs     *runlog.Logs
	sender   *sender
	relay    *relay.Relay
	registry *prometheus.Registry
	agent    string
}

func newFixture(t *testing.T, settled time.Duration) *fixture {
	t.Helper()
	agent := filepath.Join(t.TempDir(), "agent")
	logs, err := runlog.New(&runlog.Options{DataDirectory: agent})
	require.NoError(t, err)
	registry := prometheus.NewRegistry()
	fake := &sender{}
	copying, err := relay.New(relay.WithSettledBound(relay.Options{Logs: logs, Sender: fake, Registerer: registry, Namespace: "builder"}, settled))
	require.NoError(t, err)
	t.Cleanup(copying.Close)
	return &fixture{logs: logs, sender: fake, relay: copying, registry: registry, agent: agent}
}

// connect welcomes the relay with generation and the leader's offsets, then delivers.
func (f *fixture) connect(generation int64, offsets map[uuid.UUID]int64) {
	welcome := protocol.Welcome{Type: protocol.TypeWelcome, Generation: generation}
	for run, offset := range offsets {
		welcome.Assignments = append(welcome.Assignments, protocol.Assign{Type: protocol.TypeAssign, Kind: protocol.KindCommand, Assignment: run, Fence: 1, LogBytes: offset})
	}
	f.relay.Welcomed(welcome)
	f.sender.deliver(generation)
	f.relay.Deliver()
}

// write writes a whole log for run as the executor does, and ends it.
func (f *fixture) write(t *testing.T, pair runs.Pair, data []byte) {
	t.Helper()
	writer, err := f.logs.Create(pair.Assignment)
	require.NoError(t, err)
	_, err = writer.Write(data)
	require.NoError(t, err)
	require.NoError(t, writer.CloseDurably())
	f.relay.Opened(pair.Assignment, pair.Fence)
	f.logs.End(pair.Assignment)
	f.relay.Ended(pair.Assignment, pair.Fence, writer.Size())
}

func (f *fixture) awaitCopy(t *testing.T, from int64, want []byte, ends int) {
	t.Helper()
	require.Eventually(t, func() bool {
		held, sentEnds := f.sender.copied(from)
		return bytes.Equal(held, want) && len(sentEnds) >= ends
	}, 5*time.Second, time.Millisecond)
}

func pattern(size int) []byte {
	data := make([]byte, size)
	for index := range data {
		data[index] = byte('a' + index%26)
	}
	return data
}

// A log is copied in order, in frames of at most 64 KiB, from the start once a connection
// delivers, and its logEnd names its length once it is complete; nothing goes out before (B89).
func TestALogIsCopiedInOrderAndEnded(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(pair, false)
	data := pattern(150 << 10)
	fixture.write(t, pair, data)
	time.Sleep(20 * time.Millisecond)
	held, ends := fixture.sender.copied(0)
	require.Empty(t, held, "no connection delivers yet")
	require.Empty(t, ends)

	fixture.connect(1, nil)
	fixture.awaitCopy(t, 0, data, 1)
	_, ends = fixture.sender.copied(0)
	require.Equal(t, []protocol.LogEnd{{Type: protocol.TypeLogEnd, Assignment: pair.Assignment, Fence: 1, Bytes: int64(len(data))}}, ends)
	for _, frame := range fixture.sender.logs {
		require.LessOrEqual(t, len(frame.Data), 64<<10)
	}
	require.InDelta(t, float64(len(data)), testutil.ToFloat64(counter(t, fixture.registry)), 0)
}

func counter(t *testing.T, registry *prometheus.Registry) prometheus.Collector {
	t.Helper()
	return collectorOf{registry: registry, name: "builder_agent_log_bytes_total"}
}

// collectorOf exposes one family of a registry to testutil.
type collectorOf struct {
	registry *prometheus.Registry
	name     string
}

func (c collectorOf) Describe(chan<- *prometheus.Desc) {}
func (c collectorOf) Collect(metrics chan<- prometheus.Metric) {
	families, _ := c.registry.Gather()
	for _, family := range families {
		if family.GetName() == c.name {
			metrics <- prometheus.MustNewConstMetric(prometheus.NewDesc(c.name, "", nil, nil), prometheus.CounterValue, family.GetMetric()[0].GetCounter().GetValue())
		}
	}
}

// A live log is sent as it grows, a `resend` restarts the copy at its offset, and a reconnect
// resumes at the offset its welcome names, each with its logEnd again (B89).
func TestResendAndReconnectResumeAtTheLeadersOffset(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 3}
	fixture.relay.Follow(pair, false)
	fixture.connect(1, nil)
	writer, err := fixture.logs.Create(pair.Assignment)
	require.NoError(t, err)
	fixture.relay.Opened(pair.Assignment, pair.Fence)
	_, err = writer.Write([]byte("first "))
	require.NoError(t, err)
	fixture.awaitCopy(t, 0, []byte("first "), 0)
	_, err = writer.Write([]byte("second"))
	require.NoError(t, err)
	require.NoError(t, writer.CloseDurably())
	fixture.logs.End(pair.Assignment)
	fixture.relay.Ended(pair.Assignment, pair.Fence, writer.Size())
	fixture.awaitCopy(t, 0, []byte("first second"), 1)

	resend, err := json.Marshal(protocol.Resend{Type: protocol.TypeResend, Assignment: pair.Assignment, Offset: 6})
	require.NoError(t, err)
	fixture.sender.mutex.Lock()
	fixture.sender.logs, fixture.sender.ends = nil, nil
	fixture.sender.mutex.Unlock()
	require.NoError(t, fixture.relay.Resend(resend))
	fixture.awaitCopy(t, 6, []byte("second"), 1)

	fixture.sender.mutex.Lock()
	fixture.sender.logs, fixture.sender.ends = nil, nil
	fixture.sender.mutex.Unlock()
	fixture.connect(2, map[uuid.UUID]int64{pair.Assignment: 3})
	fixture.awaitCopy(t, 3, []byte("st second"), 1)
}

// A pair restored with its decided outcome has a log no writer touches again: the relay copies it
// and ends it, then removes it once settled (B86, B89).
func TestARestoredLogIsCopiedEndedAndRemovedOnceSettled(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	writer, err := fixture.logs.Create(pair.Assignment)
	require.NoError(t, err)
	_, err = writer.Write([]byte("from before the restart"))
	require.NoError(t, err)
	require.NoError(t, writer.CloseDurably())
	fixture.relay.Follow(pair, true)
	fixture.connect(1, nil)
	fixture.awaitCopy(t, 0, []byte("from before the restart"), 1)
	fixture.relay.Settled(pair, runs.EndSettled)
	require.Eventually(t, func() bool {
		_, err := os.Stat(fixture.logs.Directory(pair.Assignment))
		return os.IsNotExist(err)
	}, 5*time.Second, time.Millisecond, "the log goes once settled and ended, and its empty directory with it")
}

// A settled pair whose log never reaches a connection is removed after the bound (B89's 60 s);
// a send to a replaced connection waits for the next welcome without spinning.
func TestASettledLogGoesAfterTheBoundWithoutAConnection(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, 100*time.Millisecond)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(pair, false)
	fixture.write(t, pair, []byte("never copied"))
	fixture.relay.Welcomed(protocol.Welcome{Type: protocol.TypeWelcome, Generation: 1})
	fixture.relay.Deliver() // the sender delivers generation 0: every send fails
	time.Sleep(50 * time.Millisecond)
	fixture.relay.Settled(pair, runs.EndSettled)
	require.Eventually(t, func() bool {
		_, err := os.Stat(fixture.logs.Path(pair.Assignment))
		return os.IsNotExist(err)
	}, 5*time.Second, time.Millisecond)
	held, ends := fixture.sender.copied(0)
	require.Empty(t, held)
	require.Empty(t, ends)
}

// A pair a higher fence retired, or a welcome abandoned, loses its log before Settled returns:
// the run's next fence writes the same path (B89).
func TestAFinalSettledRemovesTheLogBeforeItReturns(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(pair, false)
	writer, err := fixture.logs.Create(pair.Assignment)
	require.NoError(t, err)
	fixture.relay.Opened(pair.Assignment, pair.Fence)
	_, err = writer.Write([]byte("of the retired fence"))
	require.NoError(t, err)
	require.NoError(t, writer.CloseDurably())
	fixture.relay.Settled(pair, runs.EndRetired)
	_, err = os.Stat(fixture.logs.Directory(pair.Assignment))
	require.True(t, os.IsNotExist(err), "gone when Settled returned")
	fixture.relay.Settled(runs.Pair{Assignment: uuid.New(), Fence: 1}, runs.EndAbandoned) // an unknown pair is ignored
}

// The removal after a leader's settled, apart from the machine's worker, never takes a log a newer
// fence of the run wrote at the same path in the meantime (B89).
func TestASettledRemovalLeavesANewerFencesLog(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, 50*time.Millisecond)
	older := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(older, false)
	fixture.write(t, older, []byte("of the older fence"))
	fixture.connect(1, nil)
	fixture.awaitCopy(t, 0, []byte("of the older fence"), 0)
	fixture.sender.deliver(0) // the logEnd fails: the copy waits out the settled bound
	require.NoError(t, os.Remove(fixture.logs.Path(older.Assignment)))
	writer, err := fixture.logs.Create(older.Assignment) // the newer fence's log at the same path
	require.NoError(t, err)
	_, err = writer.Write([]byte("of the newer fence"))
	require.NoError(t, err)
	fixture.relay.Settled(older, runs.EndSettled)
	time.Sleep(200 * time.Millisecond) // past the bound: the older copy removed what it could
	require.NoError(t, writer.Close())
	kept, err := os.ReadFile(fixture.logs.Path(older.Assignment))
	require.NoError(t, err)
	require.Equal(t, "of the newer fence", string(kept))
}

// gatedSender holds every binary frame until its gate opens: a slow server.
type gatedSender struct {
	*sender
	gate chan struct{}
}

func (g *gatedSender) SendBinary(generation int64, data []byte) error {
	<-g.gate
	return g.sender.SendBinary(generation, data)
}

// Flush waits until every copy sent its log and its logEnd on the delivering connection, and
// ends with its context when the server is too slow; what is not flushed stays to be sent (B86).
func TestFlushWaitsForTheCopiesWithinItsBound(t *testing.T) {
	t.Parallel()
	agentDirectory := filepath.Join(t.TempDir(), "agent")
	logs, err := runlog.New(&runlog.Options{DataDirectory: agentDirectory})
	require.NoError(t, err)
	slow := &gatedSender{sender: &sender{}, gate: make(chan struct{})}
	copying, err := relay.New(relay.Options{Logs: logs, Sender: slow})
	require.NoError(t, err)
	t.Cleanup(copying.Close)
	opened := false
	t.Cleanup(func() { // before Close, whatever the test's end: the held send returns
		if !opened {
			close(slow.gate)
		}
	})
	require.NoError(t, copying.Flush(t.Context()), "nothing to flush without a connection")
	fixture := &fixture{logs: logs, sender: slow.sender, relay: copying}
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	copying.Follow(pair, false)
	data := pattern(200 << 10)
	fixture.write(t, pair, data)
	fixture.connect(1, nil)

	bounded, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, copying.Flush(bounded), context.DeadlineExceeded, "a slow server: the stop's bound ends the flush")
	held, _ := slow.copied(0)
	require.Less(t, len(held), len(data), "the rest is still owed")

	close(slow.gate)
	opened = true
	require.NoError(t, copying.Flush(t.Context()))
	held, ends := slow.copied(0)
	require.Equal(t, data, held, "flushed: the whole log")
	require.Len(t, ends, 1, "and its logEnd")
}

// Close ends the copies between frames, even with frames left to send: the stop's bound is
// Flush's, never Close's.
func TestCloseEndsCopiesBetweenFrames(t *testing.T) {
	t.Parallel()
	agentDirectory := filepath.Join(t.TempDir(), "agent")
	logs, err := runlog.New(&runlog.Options{DataDirectory: agentDirectory})
	require.NoError(t, err)
	slow := &gatedSender{sender: &sender{}, gate: make(chan struct{})}
	copying, err := relay.New(relay.Options{Logs: logs, Sender: slow})
	require.NoError(t, err)
	fixture := &fixture{logs: logs, sender: slow.sender, relay: copying}
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	copying.Follow(pair, false)
	fixture.write(t, pair, pattern(300<<10))
	fixture.connect(1, nil)
	closed := make(chan struct{})
	go func() {
		copying.Close()
		close(closed)
	}()
	time.Sleep(20 * time.Millisecond) // Close is waiting for the frame held at the gate
	close(slow.gate)
	<-closed
	held, ends := slow.copied(0)
	require.LessOrEqual(t, len(held), 64<<10, "at most the frame in flight went after Close")
	require.Empty(t, ends)
}

// A retire's Settled returns at once even while the copy is stuck in a send: the run's next pair
// waits for it (B89). The log is gone when it returns.
func TestAFinalSettledDoesNotWaitForAStuckSend(t *testing.T) {
	t.Parallel()
	agentDirectory := filepath.Join(t.TempDir(), "agent")
	logs, err := runlog.New(&runlog.Options{DataDirectory: agentDirectory})
	require.NoError(t, err)
	stuck := &gatedSender{sender: &sender{}, gate: make(chan struct{})}
	copying, err := relay.New(relay.Options{Logs: logs, Sender: stuck})
	require.NoError(t, err)
	fixture := &fixture{logs: logs, sender: stuck.sender, relay: copying}
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	copying.Follow(pair, false)
	fixture.write(t, pair, pattern(100<<10))
	fixture.connect(1, nil)
	time.Sleep(20 * time.Millisecond) // the copy is in its send, held at the gate
	began := time.Now()
	copying.Settled(pair, runs.EndRetired)
	require.Less(t, time.Since(began), 10*time.Second, "the next pair does not wait for a stuck send, which waits until the gate opens below")
	_, err = os.Stat(logs.Directory(pair.Assignment))
	require.True(t, os.IsNotExist(err))
	close(stuck.gate)
	copying.Close()
}

// An earlier pair's log at the run's path is never read for the next pair: its copy reads only once
// the executor opened the pair's fresh log, and sends only that (B89).
func TestANewPairNeverSendsAnEarlierLogAtThePath(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 2}
	require.NoError(t, os.MkdirAll(fixture.logs.Directory(pair.Assignment), 0o750))
	require.NoError(t, os.WriteFile(fixture.logs.Path(pair.Assignment), []byte("the earlier fence's"), 0o600))
	fixture.relay.Follow(pair, false)
	fixture.connect(1, nil)
	time.Sleep(50 * time.Millisecond) // the copy would read now if it read before the executor opened
	held, ends := fixture.sender.copied(0)
	require.Empty(t, held)
	require.Empty(t, ends)
	require.NoError(t, os.Remove(fixture.logs.Path(pair.Assignment))) // the executor replaces what is at the path
	fixture.write(t, pair, []byte("this pair's"))
	fixture.awaitCopy(t, 0, []byte("this pair's"), 1)
}

// A Follow that comes after its execution ended still sends the log and its logEnd: the executor's
// word waits for it (B89).
func TestAFollowAfterTheEndStillSendsLogEnd(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.write(t, pair, []byte("ended before its Follow"))
	fixture.relay.Follow(pair, false)
	fixture.connect(1, nil)
	fixture.awaitCopy(t, 0, []byte("ended before its Follow"), 1)
	_, ends := fixture.sender.copied(0)
	require.Equal(t, int64(len("ended before its Follow")), ends[0].Bytes)
}

// After a reconnect whose welcome names no offset for a run the agent holds, its copy goes on from
// where it was: the log is not sent again (B89); its logEnd goes again on the new connection.
func TestAReconnectWithoutAnOffsetKeepsTheCopysOwn(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(pair, false)
	data := pattern(100 << 10)
	fixture.write(t, pair, data)
	fixture.connect(1, nil)
	fixture.awaitCopy(t, 0, data, 1)
	fixture.sender.mutex.Lock()
	fixture.sender.logs, fixture.sender.ends = nil, nil
	fixture.sender.mutex.Unlock()
	fixture.connect(2, nil)
	require.Eventually(t, func() bool {
		_, ends := fixture.sender.copied(0)
		return len(ends) == 1
	}, 5*time.Second, time.Millisecond)
	held, _ := fixture.sender.copied(0)
	require.Empty(t, held, "nothing sent again")
}

// panickingSender panics on a binary frame: a bug in a copy's path.
type panickingSender struct{ *sender }

func (panickingSender) SendBinary(int64, []byte) error { panic("a bug in the copy's path") }

// A copy that panics ends alone, says so on a wide event, and leaves Flush nothing to wait for
// (CON-001).
func TestAPanickingCopyIsReportedAndNotAwaited(t *testing.T) {
	t.Parallel()
	agentDirectory := filepath.Join(t.TempDir(), "agent")
	logs, err := runlog.New(&runlog.Options{DataDirectory: agentDirectory})
	require.NoError(t, err)
	events := make(chan map[string]any, 8)
	emitter := wideevent.EmitterFunc(func(event *wideevent.Event) { events <- event.FieldsMap() })
	fake := panickingSender{sender: &sender{}}
	copying, err := relay.New(relay.Options{Logs: logs, Sender: fake, Emitter: emitter})
	require.NoError(t, err)
	t.Cleanup(copying.Close)
	fixture := &fixture{logs: logs, sender: fake.sender, relay: copying}
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	copying.Follow(pair, false)
	fixture.write(t, pair, []byte("a log"))
	fixture.connect(1, nil)
	select {
	case fields := <-events:
		require.Contains(t, fields["error"], "panicked", "the panic is on the copy's event: %v", fields)
	case <-time.After(5 * time.Second):
		t.Fatal("no event of the panicked copy")
	}
	bounded, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, copying.Flush(bounded), "a dead copy is not waited for")
}

// A log whose durable close failed names a shorter length than the file holds: the copy sends no
// byte beyond it, and its logEnd names it (B89: an outcome names only a durable prefix).
func TestTheCopyStopsAtTheLengthTheExecutorNamed(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(pair, false)
	writer, err := fixture.logs.Create(pair.Assignment)
	require.NoError(t, err)
	fixture.relay.Opened(pair.Assignment, pair.Fence)
	_, err = writer.Write([]byte("durable, then not"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	fixture.logs.End(pair.Assignment)
	fixture.relay.Ended(pair.Assignment, pair.Fence, int64(len("durable"))) // the sync failed past it
	fixture.connect(1, nil)
	fixture.awaitCopy(t, 0, []byte("durable"), 1)
	held, ends := fixture.sender.copied(0)
	require.Equal(t, "durable", string(held), "nothing beyond the named length")
	require.Equal(t, int64(len("durable")), ends[0].Bytes)
}

// An older pair's copy that never opened its log removes nothing at its settled bound: the run's
// path may hold the newer pair's log, its writer open; the next start's orphan sweep takes what is
// left (B89).
func TestACopyThatNeverOpenedItsLogRemovesNothing(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, 50*time.Millisecond)
	older := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(older, false) // never Opened: it ended before its log
	fixture.connect(1, nil)
	writer, err := fixture.logs.Create(older.Assignment) // the newer pair's log, its writer open
	require.NoError(t, err)
	_, err = writer.Write([]byte("of the newer pair"))
	require.NoError(t, err)
	fixture.relay.Settled(older, runs.EndSettled)
	time.Sleep(200 * time.Millisecond) // past the older copy's bound
	require.NoError(t, writer.Close())
	kept, err := os.ReadFile(fixture.logs.Path(older.Assignment))
	require.NoError(t, err)
	require.Equal(t, "of the newer pair", string(kept))
}

// An older pair's copy that first steps after a newer pair replaced the run's path sends its own
// file, held open since its Opened, and neither sends nor removes the newer file (B89).
func TestAnOlderCopyNeverAdoptsTheNewerFile(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, 50*time.Millisecond)
	older := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(older, false)
	fixture.write(t, older, []byte("of the older pair")) // opened and ended, never sent: no connection yet
	require.NoError(t, os.Remove(fixture.logs.Path(older.Assignment)))
	writer, err := fixture.logs.Create(older.Assignment) // the newer pair's log takes the path, its writer open
	require.NoError(t, err)
	_, err = writer.Write([]byte("of the newer pair, which is longer than the older one"))
	require.NoError(t, err)
	fixture.connect(1, nil) // the older copy steps now
	require.Eventually(t, func() bool {
		_, ends := fixture.sender.copied(0)
		return len(ends) == 1
	}, 5*time.Second, time.Millisecond, "the older copy ends at its own file's length")
	_, ends := fixture.sender.copied(0)
	require.Equal(t, int64(len("of the older pair")), ends[0].Bytes)
	fixture.relay.Settled(older, runs.EndSettled)
	time.Sleep(200 * time.Millisecond) // past the older copy's bound
	held, _ := fixture.sender.copied(0)
	require.Equal(t, "of the older pair", string(held), "the older pair's own file goes, the newer pair's bytes never as its")
	require.NoError(t, writer.Close())
	kept, err := os.ReadFile(fixture.logs.Path(older.Assignment))
	require.NoError(t, err)
	require.Equal(t, "of the newer pair, which is longer than the older one", string(kept))
}

// openDescriptors counts the process's open descriptors.
func openDescriptors(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/dev/fd")
	require.NoError(t, err)
	return len(entries)
}

// Every way a copy ends gives its held file back, and so does a pair a final Settled took before
// its execution opened its log (B89). Not parallel: it counts the process's descriptors.
func TestEveryHeldFileIsGivenBack(t *testing.T) { //nolint:paralleltest // counts the process's descriptors
	fixture := newFixture(t, 50*time.Millisecond)
	before := openDescriptors(t)
	fixture.connect(1, nil)
	for index := range 20 {
		settled := runs.Pair{Assignment: uuid.New(), Fence: 1} // copied to its logEnd, settled
		fixture.relay.Follow(settled, false)
		fixture.write(t, settled, []byte("settled"))
		fixture.relay.Settled(settled, runs.EndSettled)

		retired := runs.Pair{Assignment: uuid.New(), Fence: 1} // retired while its execution writes
		fixture.relay.Follow(retired, false)
		writer, err := fixture.logs.Create(retired.Assignment)
		require.NoError(t, err)
		fixture.relay.Opened(retired.Assignment, retired.Fence)
		fixture.relay.Settled(retired, runs.EndRetired)
		require.NoError(t, writer.Close())
		fixture.relay.Ended(retired.Assignment, retired.Fence, writer.Size())

		early := runs.Pair{Assignment: uuid.New(), Fence: 1} // abandoned before its execution opened its log
		fixture.relay.Follow(early, false)
		fixture.relay.Settled(early, runs.EndAbandoned)
		fixture.write(t, early, []byte("opened after its end"))

		twice := runs.Pair{Assignment: uuid.New(), Fence: 1} // Opened twice, before its Follow
		fixture.write(t, twice, []byte("twice"))
		fixture.relay.Opened(twice.Assignment, twice.Fence)
		fixture.relay.Follow(twice, false)
		fixture.relay.Settled(twice, runs.EndSettled)

		unfollowed := runs.Pair{Assignment: uuid.New(), Fence: 1} // events, then a Settled without a Follow
		fixture.write(t, unfollowed, []byte("never followed"))
		fixture.relay.Settled(unfollowed, runs.EndSettled)
		_ = index
	}
	require.Eventually(t, func() bool { return openDescriptors(t) <= before }, 10*time.Second, 10*time.Millisecond,
		"every held file given back: %d open against %d before", openDescriptors(t), before)

	restored := runs.Pair{Assignment: uuid.New(), Fence: 1} // restored, then the relay closes with it open
	require.NoError(t, os.MkdirAll(fixture.logs.Directory(restored.Assignment), 0o750))
	require.NoError(t, os.WriteFile(fixture.logs.Path(restored.Assignment), []byte("restored"), 0o600))
	fixture.sender.deliver(0) // nothing goes: the copy stays open until Close
	fixture.relay.Follow(restored, true)
	pending := runs.Pair{Assignment: uuid.New(), Fence: 1} // Opened, never followed, when the relay closes
	fixture.write(t, pending, []byte("pending"))
	fixture.relay.Close()
	require.LessOrEqual(t, openDescriptors(t), before, "Close gives back what copies and pending pairs held")
}

// A pair whose file could not be opened sends nothing and leaves the stop's Flush nothing to wait
// for; its copy's event says why (B89).
func TestAPairWithoutItsFileIsNoFlushWait(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	pair := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(pair, false)
	fixture.connect(1, nil)
	fixture.relay.Opened(pair.Assignment, pair.Fence) // the path is gone already: nothing opens
	fixture.relay.Ended(pair.Assignment, pair.Fence, 5000)
	bounded, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	require.NoError(t, fixture.relay.Flush(bounded))
	held, ends := fixture.sender.copied(0)
	require.Empty(t, held)
	require.Empty(t, ends)
}

// A final Settled removes only the pair's own file: a newer pair's log at the path stays.
func TestAFinalSettledRemovesOnlyThePairsFile(t *testing.T) {
	t.Parallel()
	fixture := newFixture(t, time.Minute)
	older := runs.Pair{Assignment: uuid.New(), Fence: 1}
	fixture.relay.Follow(older, false)
	fixture.write(t, older, []byte("of the older pair"))
	require.NoError(t, os.Remove(fixture.logs.Path(older.Assignment)))
	require.NoError(t, os.WriteFile(fixture.logs.Path(older.Assignment), []byte("of the newer pair"), 0o600))
	fixture.relay.Settled(older, runs.EndRetired)
	kept, err := os.ReadFile(fixture.logs.Path(older.Assignment))
	require.NoError(t, err)
	require.Equal(t, "of the newer pair", string(kept))
}
