package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/jobs"
	jobspostgres "github.com/govengers/jobs/postgresadapter"
	"github.com/govengers/jobs/wideeventadapter"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// socketsThatHang take no notice of the context they are closed with.
type socketsThatHang struct{ release chan struct{} }

func (s socketsThatHang) Close(context.Context) error {
	<-s.release
	return nil
}

// cuttable is a server with standbys and its listener, for a drain inside a bubble. exit records
// a last resort that fired, since ending the process would take every other test with it, and lets
// go of what the drain waits for: the test then fails, where a drain that hangs for good would end
// the whole run.
type cuttable struct {
	front    *front
	accepted *acceptedConnections
	events   *said
	forced   atomic.Int32
	// held is what the drain under test waits for, closed by the test's end or the last resort.
	held func()
}

// newCuttable is made outside the bubble, as every socket of the drain is: a read deadline set
// inside one would count from the bubble's clock.
func newCuttable(t *testing.T) *cuttable {
	t.Helper()
	server := &cuttable{events: &said{}}
	values := &configuration{listenAddress: "127.0.0.1:0", metricsAddress: "127.0.0.1:0", standbys: true}
	var err error
	server.front, err = newFront(values, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: server.events}), prometheus.NewRegistry())
	require.NoError(t, err)
	server.front.exit = func(int) {
		server.forced.Add(1)
		server.accepted.take()() // and the requests it waits for
		if server.held != nil {
			server.held()
		}
	}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	server.accepted = newAcceptedConnections(listener)
	return server
}

// hold is a channel the drain under test waits on, made inside the bubble.
func (c *cuttable) hold(t *testing.T) chan struct{} {
	t.Helper()
	held := make(chan struct{})
	c.held = sync.OnceFunc(func() { close(held) })
	t.Cleanup(c.held)
	return held
}

// drain runs the drain inside a bubble, up to its cut with sockets, and answers how long it took
// on the bubble's clock: the drain's own waits and nothing of the host's load.
func (c *cuttable) drain(t *testing.T, sockets socketCloser, handOver func(context.Context)) time.Duration {
	t.Helper()
	// A test that fails in the middle of the drain leaves connections the drain waits for, on a
	// channel of the bubble, which their close outside it would end the whole run on.
	defer func() {
		if t.Failed() {
			c.accepted.take()()
		}
	}()
	started := time.Now()
	c.front.drainForStandby(t.Context(), c.accepted, sockets, handOver)
	took := time.Since(started)
	c.front.ended() // the last resort is a second behind the cut
	// one that fired all the same is over once its last word's bound is
	time.Sleep(lastWordBound) //nolint:forbidigo // the bubble's clock
	require.Zero(t, c.forced.Load(), "the drain ran into the last resort")
	return took
}

// client is a connection the server accepted, the client's end and the server's. A read of the
// client's end ends after a minute, whatever the test expects of it.
func (c *cuttable) client(t *testing.T) (client, server net.Conn) {
	t.Helper()
	client, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", c.accepted.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	server, err = c.accepted.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	require.NoError(t, client.SetReadDeadline(time.Now().Add(time.Minute)))
	return client, server
}

func requireReset(t *testing.T, client net.Conn) {
	t.Helper()
	_, err := client.Read(make([]byte, 1))
	require.ErrorIs(t, err, syscall.ECONNRESET)
}

// A socket whose close hangs holds the cut up no longer than its time.
func TestTheCutDoesNotWaitForASocketThatDoesNotClose(t *testing.T) {
	t.Parallel()
	server := newCuttable(t)
	client, _ := server.client(t)

	synctest.Test(t, func(t *testing.T) {
		took := server.drain(t, socketsThatHang{release: server.hold(t)}, server.front.handOver)

		require.Equal(t, handoverCut, took)
	})
	require.Contains(t, server.events.String(), `"sockets_unclosed":true`)
	requireReset(t, client)
}

// A job under way has until the cut, as a request has.
func TestTheCutWaitsForAJobUnderWayUntilItsTimeIsOver(t *testing.T) {
	t.Parallel()
	server := newCuttable(t)
	client, _ := server.client(t)

	synctest.Test(t, func(t *testing.T) {
		running := server.hold(t)
		server.front.jobs.Store(&running)

		require.Equal(t, handoverCut, server.drain(t, atOnce{}, server.front.handOver))
	})
	requireReset(t, client)
}

// With nothing under way the cut is at once; a connection the server never heard of again is
// reset all the same.
func TestTheCutOfAnIdleServerIsAtOnce(t *testing.T) {
	t.Parallel()
	server := newCuttable(t)
	client, _ := server.client(t)

	synctest.Test(t, func(t *testing.T) {
		done := make(chan struct{})
		close(done)
		server.front.jobs.Store(&done)

		require.Zero(t, server.drain(t, atOnce{}, server.front.handOver))
	})
	requireReset(t, client)
}

// The cut ends a job under way, which runs again without the attempt counted; one that ends on
// its own, well or not, is left as it answered.
func TestAJobCutByADrainRunsAgain(t *testing.T) {
	t.Parallel()
	failure := errors.New("the handler's own")
	cut, end := context.WithCancel(t.Context())
	defer end()
	bound := boundByCut(cut)
	require.ErrorIs(t, bound(func(context.Context, *jobs.Claim) error { return failure })(t.Context(), &jobs.Claim{}), failure)

	err := bound(func(ctx context.Context, _ *jobs.Claim) error {
		end()
		<-ctx.Done()
		return context.Cause(ctx)
	})(t.Context(), &jobs.Claim{})

	delay, snoozed := jobs.SnoozeDelay(err)
	require.True(t, snoozed, "%v", err)
	require.Zero(t, delay)

	// a claim that was under way when the cut came does not start its handler
	err = bound(func(context.Context, *jobs.Claim) error {
		t.Error("a handler started behind the cut")
		return nil
	})(t.Context(), &jobs.Claim{})
	delay, snoozed = jobs.SnoozeDelay(err)
	require.True(t, snoozed, "%v", err)
	require.Zero(t, delay)
}

// A result of the sockets' closing that is there counts, however late it is looked at.
func TestASocketsResultThatIsThereCountsPastTheCut(t *testing.T) {
	t.Parallel()
	over, end := context.WithCancel(t.Context())
	end()
	for range 100 {
		closed := make(chan error, 1)
		closed <- nil
		_, ok := closedBy(over, closed)
		require.True(t, ok)
	}
	_, ok := closedBy(over, make(chan error))
	require.False(t, ok)
}

// What a drain cuts stands in the record as ready to be taken again at once, its attempt not
// counted: the next leader runs it.
func TestAJobCutByADrainIsReadyAgainInTheRecord(t *testing.T) {
	t.Parallel()
	pool, err := pgxpool.New(t.Context(), postgres.Database(t))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	store, err := jobspostgres.New(&jobspostgres.Options{Pool: pool})
	require.NoError(t, err)
	cut, end := context.WithCancel(t.Context())
	defer end()
	events := &testapplication.Events{}
	wideEvents, err := wideeventadapter.NewMiddleware(&wideeventadapter.Options{Emitter: events})
	require.NoError(t, err)
	unfenced := func(next jobs.Handler) jobs.Handler { return next }
	worker, err := jobs.NewWorker(&jobs.WorkerOptions{
		Store: store, Middleware: jobMiddleware(cut, unfenced, wideEvents), DrainTimeout: workerDrain(true),
		Queues: map[string]jobs.QueueOptions{"held": {Concurrency: 1}},
	})
	require.NoError(t, err)
	kind := jobs.NewKind[struct{}]("test.held", &jobs.KindOptions{Queue: "held"})
	entered := make(chan struct{})
	require.NoError(t, jobs.Handle(worker, kind, func(ctx context.Context, _ *jobs.Job[struct{}]) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}))
	_, err = store.Enqueue(t.Context(), pool, kind.New(struct{}{}, nil))
	require.NoError(t, err)
	working, stop := context.WithCancel(t.Context())
	defer stop()
	ran := make(chan error, 1)
	go func() { ran <- worker.Run(working) }()
	testapplication.Receive(t, entered, time.Minute, "the job under way")

	stop() // the server's stop, then the cut
	end()

	require.NoError(t, testapplication.Receive(t, ran, time.Minute, "the worker's end"))
	var status string
	var attempt int
	var ready bool
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT status, attempt, run_at <= now() FROM govengers_jobs").Scan(&status, &attempt, &ready))
	require.Equal(t, "pending", status)
	require.Zero(t, attempt, "the cut attempt does not count")
	require.True(t, ready)
	event := events.AwaitFields(t, map[string]string{"job.kind": "test.held"})
	require.NotEqual(t, "failure", event["outcome"], "snoozed, not failed: %v", event)
}

// The leader hands over behind the cut: what was answered by then is all there is (B166).
func TestTheHandOverComesBehindTheCut(t *testing.T) {
	t.Parallel()
	server := newCuttable(t)
	pushing, accepted := server.client(t)
	server.accepted.observe(accepted, http.StateActive)

	synctest.Test(t, func(t *testing.T) {
		handedOver := false

		server.drain(t, socketsThatHang{release: closed()}, func(context.Context) {
			requireReset(t, pushing)
			handedOver = true
		})

		require.True(t, handedOver)
	})
}

// A drain the last resort overtakes says where it was, how long it had run and how long it waited
// for what was under way: a host that stood still shows, or the step that held.
func TestTheLastResortSaysWhereTheDrainWas(t *testing.T) {
	t.Parallel()
	server := newCuttable(t)

	synctest.Test(t, func(t *testing.T) {
		running := make(chan struct{}) // a job that does not end: the drain waits until the cut
		server.front.jobs.Store(&running)
		held := server.hold(t)

		server.front.drainForStandby(t.Context(), server.accepted, atOnce{}, func(context.Context) { <-held })
		server.front.ended()

		require.EqualValues(t, 1, server.forced.Load())
	})
	require.Contains(t, server.events.String(), `"stage":"hand_over"`)
	require.Contains(t, server.events.String(), fmt.Sprintf(`"elapsed_ms":%d`, handoverEnd.Milliseconds()))
	require.Contains(t, server.events.String(), fmt.Sprintf(`"waited_ms":%d`, handoverCut.Milliseconds()))
}

func closed() chan struct{} {
	channel := make(chan struct{})
	close(channel)
	return channel
}

// The routes between replicas have a port of their own, which answers them through a drain; the
// API's port, which an Ingress routes to, has none of them (B166).
func TestOnlyTheReplicasPortServesTheRoutesBetweenReplicas(t *testing.T) {
	t.Parallel()
	values := &configuration{listenAddress: "127.0.0.1:0", metricsAddress: "127.0.0.1:0", standbys: true}
	front, err := newFront(values, &testapplication.Events{}, prometheus.NewRegistry())
	require.NoError(t, err)
	answer := func(handler http.Handler, path string) int {
		answered := httptest.NewRecorder()
		handler.ServeHTTP(answered, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		if answered.Code == http.StatusNotFound {
			var body livewire.ErrorBody
			require.NoError(t, json.Unmarshal(answered.Body.Bytes(), &body))
			require.Equal(t, livewire.CodeNotFound, body.Code, path)
		}
		return answered.Code
	}
	replicas := front.replicaServer.Handler
	require.Equal(t, http.StatusServiceUnavailable, answer(replicas, replicaRoutes+"changes"), "not there yet")
	copies, _ := standbyReplication(t)
	copies.routes = http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusNoContent)
	})
	front.replicas.Store(copies)

	require.Equal(t, http.StatusNotFound, answer(front, replicaRoutes+"changes"), "the API's port")
	require.Equal(t, http.StatusNoContent, answer(replicas, replicaRoutes+"changes"))
	require.Equal(t, http.StatusNotFound, answer(replicas, "/api/v1/projects"), "nothing else is there")
	front.SetDraining()
	require.Equal(t, http.StatusNotFound, answer(front, replicaRoutes+"changes"), "a draining server's API port")
	require.Equal(t, http.StatusNoContent, answer(replicas, replicaRoutes+"changes"), "a draining leader still answers")
}
