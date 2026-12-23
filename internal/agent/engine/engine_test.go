package engine

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/events"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// fakeEngine is an Engine API on a unix socket: images by reference, and an event stream the test
// feeds, fails, ends at once or drops events of, as a daemon with a slow subscriber does.
type fakeEngine struct {
	socket    string
	mutex     sync.Mutex
	images    map[string]string // reference: id
	inspects  atomic.Int32
	opens     atomic.Int32
	failing   atomic.Int32 // the next openings that fail
	endAtOnce atomic.Bool  // every stream ends right after it opened
	queries   []url.Values
	received  []time.Time // when each event stream's request came
	events    chan events.Message
	volumes   map[string]struct{}                                                       // what every image declares volumes at
	sandboxes func(writer http.ResponseWriter, request *http.Request, path string) bool // the sandbox calls' answers, if set
}

func newFakeEngine(t *testing.T) *fakeEngine {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "engine") // a unix socket's path is short
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	fake := &fakeEngine{socket: filepath.Join(directory, "engine.sock"), images: map[string]string{}, events: make(chan events.Message)}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", fake.socket)
	require.NoError(t, err)
	server := &http.Server{Handler: http.HandlerFunc(fake.serve), ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return fake
}

func (f *fakeEngine) serve(writer http.ResponseWriter, request *http.Request) {
	path := request.URL.Path
	if strings.HasPrefix(path, "/v1.") { // the negotiated version's prefix
		path = path[strings.Index(path[1:], "/")+1:]
	}
	writer.Header().Set("Api-Version", "1.47")
	switch {
	case path == "/_ping":
		_, _ = writer.Write([]byte("OK"))
	case strings.HasPrefix(path, "/images/") && strings.HasSuffix(path, "/json"):
		f.inspects.Add(1)
		reference := strings.TrimSuffix(strings.TrimPrefix(path, "/images/"), "/json")
		f.mutex.Lock()
		id, found := f.images[reference]
		volumes := f.volumes
		f.mutex.Unlock()
		writer.Header().Set("Content-Type", "application/json")
		if !found {
			writer.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(writer).Encode(map[string]string{"message": "No such image: " + reference})
			return
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"Id": id, "Config": map[string]any{"Volumes": volumes}})
	case path == "/events":
		f.stream(writer, request)
	case f.sandboxes != nil && f.sandboxes(writer, request, path):
	default:
		http.NotFound(writer, request)
	}
}

func (f *fakeEngine) stream(writer http.ResponseWriter, request *http.Request) {
	f.opens.Add(1)
	f.mutex.Lock()
	f.queries = append(f.queries, request.URL.Query())
	f.received = append(f.received, time.Now())
	f.mutex.Unlock()
	if f.failing.Load() > 0 {
		f.failing.Add(-1)
		writer.WriteHeader(http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(http.StatusOK)
	writer.(http.Flusher).Flush()
	if f.endAtOnce.Load() {
		return
	}
	encoder := json.NewEncoder(writer)
	for {
		select {
		case message := <-f.events:
			if message.Actor.ID == dropped {
				continue // the daemon's subscriber buffer overflowed: the event is gone, the stream goes on
			}
			_ = encoder.Encode(message)
			writer.(http.Flusher).Flush()
		case <-request.Context().Done():
			return
		}
	}
}

// declare has every image declare volumes at paths.
func (f *fakeEngine) declare(paths ...string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.volumes = map[string]struct{}{}
	for _, path := range paths {
		f.volumes[path] = struct{}{}
	}
}

func (f *fakeEngine) setImage(reference, id string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.images[reference] = id
}

func (f *fakeEngine) removeImage(reference string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	delete(f.images, reference)
}

// dropped is the container id whose events the fake drops.
const dropped = "dropped"

// watched is an engine on fake whose stream runs, with what it was told.
type watched struct {
	engine     *Engine
	opened     chan bool // one per ActivityMissed: whether the stream had opened before
	containers chan containers.Event
}

func watch(t *testing.T, fake *fakeEngine) *watched {
	t.Helper()
	result := &watched{opened: make(chan bool, 64), containers: make(chan containers.Event, 8)}
	engine, err := New(&Options{
		Socket: fake.socket, Instance: "instance-1", Registerer: prometheus.NewRegistry(), Namespace: "builder",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		reopened := false
		ended <- engine.Watch(ctx, func(event containers.Event) {
			if event.Kind != containers.ActivityMissed {
				result.containers <- event
				return
			}
			result.opened <- reopened
			reopened = true
		})
	}()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-ended, context.Canceled, "the stream ends with its context")
	})
	result.engine = engine
	return result
}

// own is a die event of a container of the agent's instance.
func own(id string) events.Message {
	return events.Message{Type: events.ContainerEventType, Action: events.ActionDie, Actor: events.Actor{ID: id, Attributes: map[string]string{"builder.agent": "instance-1"}}}
}

// A digest is read at each lookup, so a moved tag is seen at once; an image the runtime lacks is
// model.ErrImageMissing, an answer and no failed call (B91).
func TestADigestIsReadAtEachLookup(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	engine, err := New(&Options{
		Socket: fake.socket, Instance: "instance-1", Registerer: prometheus.NewRegistry(), Namespace: "builder",
	})
	require.NoError(t, err)
	defer func() { _ = engine.Close() }()
	fake.setImage("example.com/sandbox:1", "sha256:aaa")
	id, err := engine.Digest(t.Context(), "example.com/sandbox:1")
	require.NoError(t, err)
	require.Equal(t, "sha256:aaa", id)
	fake.setImage("example.com/sandbox:1", "sha256:bbb") // a pull moved the tag
	id, err = engine.Digest(t.Context(), "example.com/sandbox:1")
	require.NoError(t, err)
	require.Equal(t, "sha256:bbb", id, "never a digest held from before")
	_, err = engine.Digest(t.Context(), "example.com/missing:1")
	require.ErrorIs(t, err, model.ErrImageMissing)
	require.Equal(t, int32(3), fake.inspects.Load(), "an inspection per lookup")
	require.InDelta(t, 3, testutil.ToFloat64(engine.metrics.Calls.WithLabelValues(callImageInspect, containers.OutcomeOK)), 0)
}

// The stream asks for the events of containers labelled with the agent's instance under B90's
// literal label, from a time taken before its opening, and hands only those on.
func TestTheStreamCarriesTheAgentsOwnContainerEvents(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	before := time.Now()
	watching := watch(t, fake)
	require.False(t, <-watching.opened, "the first opening")
	fake.mutex.Lock()
	query, received := fake.queries[0], fake.received[0]
	fake.mutex.Unlock()
	var filters map[string]map[string]bool
	require.NoError(t, json.Unmarshal([]byte(query.Get("filters")), &filters))
	require.Equal(t, map[string]map[string]bool{"type": {"container": true}, "label": {"builder.agent=instance-1": true}}, filters)
	since, err := strconv.ParseFloat(query.Get("since"), 64)
	require.NoError(t, err)
	require.LessOrEqual(t, float64(before.Add(-time.Second).UnixNano())/1e9, since)
	require.LessOrEqual(t, since, float64(received.UnixNano())/1e9, "from a time taken before the request came")

	other := events.Message{Type: events.ContainerEventType, Action: events.ActionDie, Actor: events.Actor{ID: "c0", Attributes: map[string]string{"builder.agent": "instance-2"}}}
	fake.events <- other
	fake.events <- own("c1")
	require.Equal(t, "c1", (<-watching.containers).Container)
	select {
	case event := <-watching.containers:
		t.Fatalf("another instance's event reached the agent: %v", event)
	case <-time.After(100 * time.Millisecond):
	}
}

// Openings that fail are tried again with backoff; the first stream that opens is no reopening,
// and no stream ended yet (RES-003).
func TestFailedOpeningsBackOff(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	fake.failing.Store(3)
	watching := watch(t, fake)
	require.False(t, <-watching.opened, "the first stream that opened is no reopening")
	require.Equal(t, int32(4), fake.opens.Load())
	require.InDelta(t, 3, testutil.ToFloat64(watching.engine.metrics.Calls.WithLabelValues(callEvents, containers.OutcomeError)), 0)
	require.Zero(t, testutil.ToFloat64(watching.engine.metrics.Restarts), "no stream had ended")
}

// Streams that end at once are opened again with a growing wait, never in a hot loop; each later
// opening is a reopening, which the agent answers by listing its containers (B88, RES-003).
func TestStreamsThatEndAtOnceBackOff(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	fake.endAtOnce.Store(true)
	watching := watch(t, fake)
	time.Sleep(1500 * time.Millisecond)
	opens := fake.opens.Load()
	require.GreaterOrEqual(t, opens, int32(3))
	require.LessOrEqual(t, opens, int32(6), "waits of 0.1, 0.2, 0.4 and 0.8 s: no hot loop")
	require.False(t, <-watching.opened)
	require.True(t, <-watching.opened, "a reopening")
	require.Positive(t, testutil.ToFloat64(watching.engine.metrics.Restarts))
}

// The daemon drops the events of a slow subscriber without ending its stream: a dropped event is
// gone and nothing says so, the stream goes on. So the agent learns of its containers' state only
// from their events and from listing them at every reopening (B88), never from a digest kept by
// events (B91).
func TestADroppedEventIsGoneWithoutAReopening(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	watching := watch(t, fake)
	require.False(t, <-watching.opened)
	fake.events <- own(dropped)
	fake.events <- own("c2")
	require.Equal(t, "c2", (<-watching.containers).Container, "the first event was dropped")
	require.Empty(t, watching.opened, "and the stream did not reopen")
}

// Ping answers whether the runtime answers, the agent's readiness check of the runtime (B101).
func TestPingAnswersWhetherTheRuntimeAnswers(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	engine, err := New(&Options{
		Socket: fake.socket, Instance: "instance-1", Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	defer func() { _ = engine.Close() }()
	require.NoError(t, engine.Ping(t.Context()))
	gone, err := New(&Options{
		Socket: filepath.Join(filepath.Dir(fake.socket), "none.sock"), Instance: "instance-1", Registerer: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	defer func() { _ = gone.Close() }()
	require.ErrorContains(t, gone.Ping(t.Context()), "the container runtime does not answer")
	require.InDelta(t, 1, testutil.ToFloat64(gone.metrics.Calls.WithLabelValues(callPing, containers.OutcomeError)), 0)
}

// A kill for memory and an exit reach the watcher as what they are: a killed child must not end
// its container's run (B88).
func TestAMemoryKillIsNotToldAsAnExit(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	watching := watch(t, fake)
	<-watching.opened
	killed := own("c1")
	killed.Action = events.ActionOOM
	fake.events <- killed
	fake.events <- own("c1")
	require.Equal(t, containers.Event{Kind: containers.MemoryKill, Container: "c1"}, <-watching.containers)
	require.Equal(t, containers.Event{Kind: containers.ContainerExited, Container: "c1"}, <-watching.containers)
}
