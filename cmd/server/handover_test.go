package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"syscall"
	"testing"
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

// drained is a server with standbys that carries one connection with a request under way, drained
// to its cut with sockets and, if not nil, a job worker that runs until jobs is closed. It
// answers the connection's client's end and how long the drain took.
func drained(t *testing.T, sockets socketCloser, running *chan struct{}) (client net.Conn, took time.Duration, events *said) {
	t.Helper()
	events = &said{}
	values := &configuration{listenAddress: "127.0.0.1:0", metricsAddress: "127.0.0.1:0", standbys: true}
	front, err := newFront(values, wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: events}), prometheus.NewRegistry())
	require.NoError(t, err)
	front.exit = func(int) { panic("the drain ran into the last resort") }
	t.Cleanup(front.ended)
	if running != nil {
		front.jobs.Store(running)
	}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	accepted := newAcceptedConnections(listener)
	client, err = (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	_, err = accepted.Accept()
	require.NoError(t, err)

	started := time.Now()
	front.drainForStandby(t.Context(), accepted, sockets, front.handOver)
	front.ended() // the last resort is a second behind the cut
	return client, time.Since(started), events
}

func requireReset(t *testing.T, client net.Conn) {
	t.Helper()
	require.NoError(t, client.SetReadDeadline(time.Now().Add(time.Minute)))
	_, err := client.Read(make([]byte, 1))
	require.ErrorIs(t, err, syscall.ECONNRESET)
}

// A socket whose close hangs holds the cut up no longer than its time.
func TestTheCutDoesNotWaitForASocketThatDoesNotClose(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	defer close(release)

	client, took, events := drained(t, socketsThatHang{release: release}, nil)

	require.InDelta(t, handoverCut.Seconds(), took.Seconds(), 1)
	require.Contains(t, events.String(), `"sockets_unclosed":true`)
	requireReset(t, client)
}

// A job under way has until the cut, as a request has.
func TestTheCutWaitsForAJobUnderWayUntilItsTimeIsOver(t *testing.T) {
	t.Parallel()
	running := make(chan struct{})

	client, took, _ := drained(t, atOnce{}, &running)

	require.InDelta(t, handoverCut.Seconds(), took.Seconds(), 1)
	requireReset(t, client)
}

// With nothing under way the cut is at once; a connection the server never heard of again is
// reset all the same.
func TestTheCutOfAnIdleServerIsAtOnce(t *testing.T) {
	t.Parallel()
	done := make(chan struct{})
	close(done)

	client, took, _ := drained(t, atOnce{}, &done)

	require.Less(t, took, handoverCut/2)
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

// pair is a connection of accepted with a request under way: the client's end and the server's.
func pair(t *testing.T, accepted *acceptedConnections) (client, server net.Conn) {
	t.Helper()
	client, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", accepted.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	server, err = accepted.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	accepted.observe(server, http.StateActive)
	return client, server
}

// The leader hands over behind the cut: what was answered by then is all there is (B166).
func TestTheHandOverComesBehindTheCut(t *testing.T) {
	t.Parallel()
	values := &configuration{listenAddress: "127.0.0.1:0", metricsAddress: "127.0.0.1:0", standbys: true}
	front, err := newFront(values, &testapplication.Events{}, prometheus.NewRegistry())
	require.NoError(t, err)
	front.exit = func(int) { panic("the drain ran into the last resort") }
	t.Cleanup(front.ended)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })
	accepted := newAcceptedConnections(listener)
	pushing, _ := pair(t, accepted)
	handedOver := false

	front.drainForStandby(t.Context(), accepted, socketsThatHang{release: closed()}, func(context.Context) {
		requireReset(t, pushing)
		handedOver = true
	})

	require.True(t, handedOver)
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
