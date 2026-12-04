package engine

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/moby/moby/api/types/events"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// fakeEngine is an Engine API on a unix socket: images by reference, and an event stream the
// test feeds and ends.
type fakeEngine struct {
	socket   string
	mutex    sync.Mutex
	images   map[string]string // reference: id
	inspects atomic.Int32
	streams  atomic.Int32
	events   chan events.Message
	end      chan struct{} // closing it ends the open stream
}

func newFakeEngine(t *testing.T) *fakeEngine {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "engine") // a unix socket's path is short
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	fake := &fakeEngine{
		socket: filepath.Join(directory, "engine.sock"), images: map[string]string{},
		events: make(chan events.Message), end: make(chan struct{}),
	}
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
		f.mutex.Unlock()
		writer.Header().Set("Content-Type", "application/json")
		if !found {
			writer.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(writer).Encode(map[string]string{"message": "No such image: " + reference})
			return
		}
		_ = json.NewEncoder(writer).Encode(map[string]string{"Id": id})
	case path == "/events":
		f.stream(writer, request)
	default:
		http.NotFound(writer, request)
	}
}

func (f *fakeEngine) stream(writer http.ResponseWriter, request *http.Request) {
	f.streams.Add(1)
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(http.StatusOK)
	writer.(http.Flusher).Flush()
	f.mutex.Lock()
	end := f.end
	f.mutex.Unlock()
	encoder := json.NewEncoder(writer)
	for {
		select {
		case message := <-f.events:
			_ = encoder.Encode(message)
			writer.(http.Flusher).Flush()
		case <-end:
			return
		case <-request.Context().Done():
			return
		}
	}
}

func (f *fakeEngine) setImage(reference, id string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if id == "" {
		delete(f.images, reference)
		return
	}
	f.images[reference] = id
}

// endStream ends the open event stream, as a daemon restart does.
func (f *fakeEngine) endStream() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	close(f.end)
	f.end = make(chan struct{})
}

// watched is an engine on fake whose stream runs, with what it was told.
type watched struct {
	engine     *Engine
	opened     chan bool
	containers chan events.Message
}

func watch(t *testing.T, fake *fakeEngine) *watched {
	t.Helper()
	result := &watched{opened: make(chan bool, 8), containers: make(chan events.Message, 8)}
	engine, err := New(&Options{
		Socket: fake.socket, Instance: "instance-1", Registerer: prometheus.NewRegistry(), Namespace: "builder",
		ContainerEvent: func(event events.Message) { result.containers <- event },
		Opened:         func(reopened bool) { result.opened <- reopened },
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- engine.Watch(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-ended, context.Canceled, "the stream ends with its context")
	})
	result.engine = engine
	require.False(t, <-result.opened, "the first opening")
	return result
}

// A digest is read once and then held: no inspection per run; an image event reads it again
// (B91). An image the runtime lacks is model.ErrImageMissing until an event brings it.
func TestADigestIsReadOnceAndKeptCurrentByImageEvents(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	fake.setImage("example.com/sandbox:1", "sha256:aaa")
	watching := watch(t, fake)

	for range 3 {
		id, err := watching.engine.Digest(t.Context(), "example.com/sandbox:1")
		require.NoError(t, err)
		require.Equal(t, "sha256:aaa", id)
	}
	require.Equal(t, int32(1), fake.inspects.Load(), "read once")
	_, err := watching.engine.Digest(t.Context(), "example.com/missing:1")
	require.ErrorIs(t, err, model.ErrImageMissing)
	_, err = watching.engine.Digest(t.Context(), "example.com/missing:1")
	require.ErrorIs(t, err, model.ErrImageMissing)
	require.Equal(t, int32(2), fake.inspects.Load(), "a missing image is held too")

	fake.setImage("example.com/sandbox:1", "sha256:bbb") // a pull moved the tag
	fake.setImage("example.com/missing:1", "sha256:ccc")
	fake.events <- events.Message{Type: events.ImageEventType, Action: events.ActionPull, Actor: events.Actor{ID: "sha256:bbb"}}
	require.Eventually(t, func() bool {
		id, err := watching.engine.Digest(t.Context(), "example.com/sandbox:1")
		return err == nil && id == "sha256:bbb"
	}, 5*time.Second, 10*time.Millisecond)
	id, err := watching.engine.Digest(t.Context(), "example.com/missing:1")
	require.NoError(t, err)
	require.Equal(t, "sha256:ccc", id, "the event brought it")
	inspected := testutil.ToFloat64(watching.engine.metrics.calls.WithLabelValues(callImageInspect, outcomeOK))
	require.InDelta(t, float64(fake.inspects.Load()), inspected, 0, "a missing image is an answer, not a failed call")
}

// A stream that ends is opened again at once; every held digest is read again before it is
// answered, since events may have been lost meanwhile (B91).
func TestAnEndedStreamIsOpenedAgainAndTheDigestsReadAgain(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	fake.setImage("example.com/sandbox:1", "sha256:aaa")
	watching := watch(t, fake)
	_, err := watching.engine.Digest(t.Context(), "example.com/sandbox:1")
	require.NoError(t, err)

	fake.setImage("example.com/sandbox:1", "sha256:bbb") // changed while no event reached the agent
	fake.endStream()
	require.True(t, <-watching.opened, "opened again")
	require.Equal(t, int32(2), fake.streams.Load())
	require.InDelta(t, 1, testutil.ToFloat64(watching.engine.metrics.restarts), 0)
	id, err := watching.engine.Digest(t.Context(), "example.com/sandbox:1")
	require.NoError(t, err)
	require.Equal(t, "sha256:bbb", id, "read again after the reopening")
}

// The one stream carries the events of the agent's own containers, by its instance label, to
// ContainerEvent; another instance's are not the agent's.
func TestTheStreamCarriesTheAgentsOwnContainerEvents(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	watching := watch(t, fake)
	other := events.Message{Type: events.ContainerEventType, Action: events.ActionDie, Actor: events.Actor{ID: "c0", Attributes: map[string]string{InstanceLabel: "instance-2"}}}
	own := events.Message{Type: events.ContainerEventType, Action: events.ActionDie, Actor: events.Actor{ID: "c1", Attributes: map[string]string{InstanceLabel: "instance-1"}}}
	fake.events <- other
	fake.events <- own
	require.Equal(t, "c1", (<-watching.containers).Actor.ID)
	select {
	case event := <-watching.containers:
		t.Fatalf("another instance's event reached the agent: %v", event)
	case <-time.After(100 * time.Millisecond):
	}
}

// Ping answers whether the runtime answers, the agent's readiness check of the runtime (B101).
func TestPingAnswersWhetherTheRuntimeAnswers(t *testing.T) {
	t.Parallel()
	fake := newFakeEngine(t)
	watching := watch(t, fake)
	require.NoError(t, watching.engine.Ping(t.Context()))
	gone, err := New(&Options{
		Socket: filepath.Join(filepath.Dir(fake.socket), "none.sock"), Instance: "instance-1", Registerer: prometheus.NewRegistry(),
		Opened: func(bool) {},
	})
	require.NoError(t, err)
	defer func() { _ = gone.Close() }()
	require.ErrorContains(t, gone.Ping(t.Context()), "the container runtime does not answer")
	require.InDelta(t, 1, testutil.ToFloat64(gone.metrics.calls.WithLabelValues(callPing, outcomeError)), 0)
}
