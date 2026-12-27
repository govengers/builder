package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/leaderaddress"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// front is what the server serves from its start: the API's listener, first with the standby's
// handler and from the leadership on with the router, the metrics' listener and the probes. It
// holds the application once the server leads.
type front struct {
	api     *http.Server
	metrics *http.Server
	health  *health.Health
	emitter wideevent.Emitter
	// metricsRegistry is the service's own registry (MET-002).
	metricsRegistry *prometheus.Registry
	handler         atomic.Pointer[http.Handler]
	current         atomic.Pointer[application]
	// couldLead answers what keeps a server that waits from taking over (B164), nil before it waits
	// for the database's lock and without STANDBYS.
	couldLead atomic.Pointer[func() error]
	// replicasBound is the address the replicas' listener took, nil before it listens and without
	// STANDBYS.
	replicasBound net.Addr
	// replicaServer serves the replicas' port (serveReplicas), nil without STANDBYS.
	replicaServer *http.Server
	// address names the leader in the cluster's Service (B164), nil without LEADER_SERVICE.
	address *leaderaddress.Address
	// checkStorage replaces the check of the data directory in tests; nil is datadir.Probe.
	checkStorage func(string) error
	// startupBound replaces startupBound in tests; 0 is that one.
	startupBound time.Duration
	// draining says that the server stops: it is no standby to count on (B164).
	draining atomic.Bool
	// replicas serves the routes between replicas, with STANDBYS only (B166).
	replicas atomic.Pointer[replication]
	// accepted are the API's connections with standbys, set before the first is served; nil without.
	accepted *acceptedConnections
	// standby answers until the server leads; unavailable answers a server with standbys that drains.
	standby     http.Handler
	unavailable http.Handler
	standbys    bool
	exit        func(code int) // os.Exit, in run behind the output's last write (B173); a test's own
	lastResort  *time.Timer    // ends a drain that did not end; nil before one
	// drain is where the drain with standbys is, nil before one.
	drain atomic.Pointer[drainProgress]
	// cut ends at a drain's cut what writes, and the jobs under way with it; nil without standbys,
	// where the jobs have a drain of their own.
	cut context.Context //nolint:containedctx // one lifetime of the process, set before the application is wired
	// jobs is closed once the job worker's run returned, nil before there is one.
	jobs atomic.Pointer[chan struct{}]

	// leadership is the leadership's metrics, registered before the wait for the data
	// directory's lock, so a standby reports itself.
	leadership *leadership.Metrics
	// absence are the absent agents' series, registered with it: a standby has them at 0 (B152).
	absence *service.AgentAbsence

	mutex    sync.Mutex
	dataLock *datadir.Held // held until the process ends; released by close
	// release releases the data lock: Held.Unlock, but a failing one in the tests of a release
	// that failed.
	release func(*datadir.Held) error
	leader  *leadership.Leader
	pool    *pgxpool.Pool
}

// newFront builds the probes, which name the server's state until it leads (B81: a standby
// answers /api/health with 200 and /api/ready with 503), and the two servers.
func newFront(values *configuration, emitter wideevent.Emitter, metrics *prometheus.Registry) (*front, error) {
	leadershipMetrics, err := leadership.NewMetrics(metrics, server.Namespace)
	if err != nil {
		return nil, err
	}
	absence, err := service.NewAgentAbsence(metrics, server.Namespace)
	if err != nil {
		return nil, err
	}
	created := &front{
		emitter: emitter, metricsRegistry: metrics, leadership: leadershipMetrics, absence: absence, release: (*datadir.Held).Unlock,
		standbys: values.standbys, exit: os.Exit,
	}
	if values.leaderService != "" { // registered here, so a standby reports it too
		if created.address, err = newLeaderAddress(values, emitter, metrics); err != nil {
			return nil, err
		}
	}
	probes, err := health.New(&health.Options{Checks: map[string]health.Check{
		"leadership": created.check(func(running *application) health.Check { return running.leader.Ready }),
		"database":   created.check(func(running *application) health.Check { return running.ping }),
		"sandboxes":  created.check(func(running *application) health.Check { return running.dispatcher.Ready }),
	}, OnCheckFailure: recordUnready(emitter)})
	if err != nil {
		return nil, err
	}
	created.health = probes
	created.standby, created.unavailable = standbyHandler(probes), unavailableHandler(probes)
	created.handler.Store(&created.standby)
	created.api = newServer(values.listenAddress, created)
	if values.standbys {
		created.replicaServer = newServer(values.replicaAddress, http.HandlerFunc(created.serveReplicas))
	}
	created.metrics, err = telemetry.NewMetricsServer(&telemetry.MetricsServerOptions{Registry: metrics, Address: values.metricsAddress})
	if err != nil {
		return nil, err
	}
	return created, nil
}

// retryAfterSeconds is what a 503 tells a client to wait: another server leads within seconds.
const retryAfterSeconds = "1"

// standbyRoute is the readiness of a server among standbys in a cluster (B164): it leads,
// paused or not, or it is warm. /api/ready keeps meaning that it leads.
const standbyRoute = "/api/standby"

// handOver is a stopping leader's last word to its standbys, behind the cut of what else was under
// way (B166); the replicas' streams end with it.
func (f *front) handOver(ctx context.Context) {
	if copies := f.replicas.Load(); copies != nil {
		copies.handOver(ctx)
		copies.end()
	}
}

// SetDraining withdraws both readinesses, at the start of the drain (LAY-003).
func (f *front) SetDraining() {
	f.draining.Store(true)
	f.health.SetDraining()
}

// ServeHTTP is the API's port: it answers standbyRoute itself, before the leadership and after it,
// and with STANDBYS 404 to the routes between replicas, which have a port of their own; every other
// request is the standby's handler's or the router's.
func (f *front) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	// whatever a draining server among standbys refuses, the next leader answers soon
	if f.standbys && f.draining.Load() && request.URL.Path != health.LivenessRoute {
		writer.Header().Set("Retry-After", retryAfterSeconds)
	}
	if request.URL.Path == standbyRoute && (request.Method == http.MethodGet || request.Method == http.MethodHead) {
		// the application is there from the first leadership on, through every pause
		if !f.draining.Load() && (f.current.Load() != nil || f.warm()) {
			f.health.LivenessHandler().ServeHTTP(writer, request)
			return
		}
		_, body := livewire.ResponseFor(errStandby)
		writeJSON(writer, http.StatusServiceUnavailable, body)
		return
	}
	if f.standbys && strings.HasPrefix(request.URL.Path, replicaRoutes) {
		writeNotFound(writer)
		return
	}
	if f.standbys && f.draining.Load() {
		// the next leader answers (B160); the listener stays, so that the client hears it
		writer.Header().Set("Connection", "close")
		f.unavailable.ServeHTTP(writer, request)
		return
	}
	(*f.handler.Load()).ServeHTTP(writer, request)
}

// serveReplicas is the replicas' port, which no Ingress names (B166): the routes between replicas,
// of a standby and of the leader alike, through a pause and a drain, so that the standbys get what
// this leader has; 503 until they are there, 404 for every other path.
func (f *front) serveReplicas(writer http.ResponseWriter, request *http.Request) {
	if !strings.HasPrefix(request.URL.Path, replicaRoutes) {
		writeNotFound(writer)
		return
	}
	copies := f.replicas.Load()
	if copies == nil {
		f.unavailable.ServeHTTP(writer, request)
		return
	}
	copies.ServeHTTP(writer, request)
}

// writeNotFound answers 404 with the one error body.
func writeNotFound(writer http.ResponseWriter) {
	_, body := livewire.ResponseFor(livewire.NotFound())
	writeJSON(writer, http.StatusNotFound, body)
}

// warm says whether this server, which waits, is one to count on: it could take over now.
func (f *front) warm() bool {
	couldLead := f.couldLead.Load()
	return couldLead != nil && (*couldLead)() == nil
}

// check is a readiness check of the application, which fails while the server is a standby.
func (f *front) check(checkOf func(running *application) health.Check) health.Check {
	return func(ctx context.Context) error {
		running := f.current.Load()
		if running == nil {
			return errStandby
		}
		return checkOf(running)(ctx)
	}
}

// errStandby is the readiness of a server that waits for its leadership.
var errStandby = errors.New("standby: the server waits for the data directory's lock or the database's leadership")

// standbyHandler is what a server that waits for its leadership serves: unavailableHandler's
// answers, and to an agent's dial the word that it is not the leader.
func standbyHandler(probes *health.Health) http.Handler {
	mux := unavailableHandler(probes)
	mux.HandleFunc("GET "+controller.AgentSocketRoute, controller.RefuseAgent) // a standby is not the leader: 4503 (B82)
	return mux
}

// unavailableHandler serves the probes and answers every other route 503 with the one error body.
func unavailableHandler(probes *health.Health) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET "+health.LivenessRoute, probes.LivenessHandler())
	mux.Handle("GET "+health.ReadinessRoute, probes.ReadinessHandler())
	_, body := livewire.ResponseFor(errStandby)
	mux.HandleFunc("/", func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Retry-After", retryAfterSeconds)
		writeJSON(writer, http.StatusServiceUnavailable, body)
	})
	return mux
}

// lead takes the data directory's lock and the leadership of the database (B81) and wires the
// application on it. It answers nil without an application when ctx ended first. Nothing of the
// application serves and nothing of the record is written yet: publish does both, once the
// leadership is established. With STANDBYS the routes between replicas serve from here on, and the
// data directory follows the leader's until this server is the leader (B166).
func lead(ctx context.Context, front *front, values *configuration) (*application, error) {
	dataLock, err := lockDataDirectory(ctx, values.execution.dataDirectory, front.emitter)
	if err != nil {
		return nil, stopped(ctx, err)
	}
	front.mutex.Lock()
	front.dataLock = dataLock
	front.mutex.Unlock()
	installation, err := settledInstallation(ctx, values, front.emitter)
	if err != nil {
		return nil, stopped(ctx, err)
	}
	var ready *prepared
	prepareNow := func() (err error) {
		ready, err = prepare(values, installation, front.metricsRegistry, front.emitter)
		return err
	}
	// With standbys all of it happens before the wait, so a takeover waits for none of it; without
	// them it follows the leadership, as it always did (B160).
	if values.standbys {
		if err := prepareNow(); err != nil {
			return nil, err
		}
	}
	leader, copies, err := front.takeLeadership(ctx, values, installation, ready)
	if err != nil {
		return nil, stopped(ctx, err)
	}
	front.mutex.Lock()
	front.leader = leader
	front.mutex.Unlock()
	pool, err := openDatabase(ctx, values, front.metricsRegistry, leader)
	if err != nil {
		return nil, err
	}
	front.mutex.Lock()
	front.pool = pool
	front.mutex.Unlock()
	if !values.standbys {
		if err := prepareNow(); err != nil {
			return nil, err
		}
	}
	wired := values.applicationOptions()
	wired.Pool, wired.Leader, wired.Installation, wired.Prepared, wired.Cut = pool, leader, installation, ready, front.cut
	wired.Health, wired.Emitter, wired.Metrics, wired.AgentAbsence = front.health, front.emitter, front.metricsRegistry, front.absence
	wired.StartupBound = front.startupBound
	running, err := copies.application(ctx, wired)
	if err != nil {
		return nil, stopped(ctx, err) // a stop during the start's reads (the seal keys' check) is no failed start
	}
	return running, nil
}

// newLeader is this server's side of the leadership, which its own disk decides about where
// there are standbys (B160).
func newLeader(ctx context.Context, front *front, values *configuration, installation uuid.UUID, copies **replication) (*leadership.Leader, error) {
	options := &leadership.Options{
		DatabaseURL: values.databaseURL, Installation: installation, Migrate: database.MigrateSession,
		Standbys: values.standbys, Release: version, Address: peerAddress(values.podAddress, front.replicasBound),
		Repository: repository.NewLeadershipRepository(), Emitter: front.emitter, Metrics: front.leadership,
	}
	if values.standbys {
		options.HandedOver = front.leaveSoon
	}
	if err := guardByStorage(ctx, values, front.emitter, options, front.checkStorage); err != nil {
		return nil, err
	}
	if values.standbys {
		askCopies(options, copies) // after the disk's guard, which it asks as well
	}
	leader, err := leadership.New(options)
	if err != nil {
		return nil, err
	}
	// The server waits for the database's lock next: among standbys it is one to count on while it
	// could take that over (B164).
	if values.standbys {
		couldLead := leader.CouldLead
		front.couldLead.Store(&couldLead)
	}
	return leader, nil
}

// handedOverExit is how long a server that handed its leadership over is there at most.
const handedOverExit = 2 * time.Second

// lastWriteBound is the share of handedOverExit left for a forced end to write the queued output
// out, which its exit waits for no longer (B173).
const lastWriteBound = time.Second

// leaveSoon ends the process of a server that handed over, if the ordinary way has not by then: a
// call on its failed disk may never return.
func (f *front) leaveSoon() {
	time.AfterFunc(handedOverExit-lastWriteBound, func() { f.leave(handedOverExit - lastWriteBound) })
}

// lastWordBound is how long a process that ends itself waits for its last event to get out.
const lastWordBound = 200 * time.Millisecond

// leave ends the process, which did not end in order within after, and says so beside it: the
// output may lie on the failed disk, and the exit waits for it no longer than lastWordBound.
func (f *front) leave(after time.Duration) {
	told := make(chan struct{})
	go func() {
		defer close(told)
		defer func() { _ = recover() }() // CON-001: the process ends anyway
		we := wideevent.Begin(f.emitter, "shutdown.forced")
		we.Int64("shutdown.after_ms", after.Milliseconds()).Bool("degraded", true)
		if progress := f.drain.Load(); progress != nil {
			we.String("shutdown.stage", progress.stage).Int64("shutdown.elapsed_ms", time.Since(progress.started).Milliseconds()).
				Int64("shutdown.waited_ms", progress.waited.Milliseconds())
		}
		we.Success()
		we.Emit()
	}()
	select {
	case <-told:
	case <-time.After(lastWordBound):
	}
	f.exit(1)
}

// syncFailed ends a server whose disk did not sync a directory of the copies (B166): leader and
// standby alike, so that the lock is free for another and the next start reads from the disk what
// is there.
func (f *front) syncFailed(name string, err error) {
	we := wideevent.Begin(f.emitter, "storage.sync_failed")
	we.String("storage.path", name).Bool("degraded", true).Failure(err)
	we.Emit()
	f.leave(0)
}

// takeLeadership queues for the leadership and takes it. With STANDBYS the copies follow the leader
// while it waits, built before the first question whether this server may lead, and end once the
// leadership is taken, before the application touches the data directory (B166). Without them
// copies is nil.
func (f *front) takeLeadership(ctx context.Context, values *configuration, installation uuid.UUID, ready *prepared) (leader *leadership.Leader, copies *replication, err error) {
	if leader, err = newLeader(ctx, f, values, installation, &copies); err != nil {
		return nil, nil, err
	}
	if !values.standbys {
		return leader, nil, leader.Acquire(ctx)
	}
	if copies, err = newReplication(ctx, f, values, leader, ready.clients); err != nil {
		return nil, nil, err
	}
	f.replicas.Store(copies)
	defer copies.follow(ctx)() // the follower ends before the application touches the data directory
	return leader, copies, leader.Acquire(ctx)
}

// applicationOptions is what the settings say of the application; lead adds what it wired.
func (values *configuration) applicationOptions() *applicationOptions {
	return &applicationOptions{
		AllowedOrigins: values.allowedOrigins, Version: version, Execution: values.execution, Figures: values.figures, Housekeeping: values.housekeeping,
		Origin: values.origin, InsecureSessionCookie: values.insecureSessionCookie,
		AgentGrace: time.Duration(values.agentGraceSeconds) * time.Second, Standbys: values.standbys,
	}
}

// publish runs the startup tasks once the leadership is established (the start's reconciliation
// completed, B66, B81): it stores the first admin key, keeps the fact partitions (B41) and asks
// for the housekeeping pass (B75).
// Then it hands the API's listener to the router and readiness to the application. Until then
// the standby's handler answers, liveness 200 and everything else 503.
func (f *front) publish(ctx context.Context, running *application, bootstrapAdminKey string) error {
	if err := running.startupTasks(ctx, f.emitter, bootstrapAdminKey, f.startupBound); err != nil {
		return stopped(ctx, err)
	}
	f.current.Store(running)
	router := running.router
	f.handler.Store(&router)
	we := wideevent.Begin(f.emitter, "startup.lead")
	we.Int64("leadership.epoch", running.leader.Epoch()).String("leadership.session", running.leader.ApplicationName()).Success()
	we.Emit()
	return nil
}

// startupBound is how long each database call of a start may take between the admission and the
// router's start. Nothing else ends one that never answers, and the server would stay closed for as
// long as it leads.
const startupBound = 30 * time.Second

// withinBound runs call with a bound of its own, startupBound for 0, and says whether the bound cut
// it: such a call is no failure of the start, and runs again.
func withinBound(ctx context.Context, bound time.Duration, call func(ctx context.Context) error) (cut bool, err error) {
	// no deadline: a commit that began late in the bound keeps its time
	bounded, stop := database.BoundContext(ctx, cmp.Or(bound, startupBound))
	defer stop()
	err = call(bounded)
	return err != nil && ctx.Err() == nil && errors.Is(bounded.Err(), context.DeadlineExceeded), err
}

// startupTasks run the startup's writes once the server leads, each fenced like every write and
// bounded on its own: a pause during them (B81: a loss during the start pauses) ends them, and they
// run again once the server leads again, as they do after a bound cut the admin key or the
// housekeeping request; all are idempotent. The facts' maintenance never stops the start. Any other
// failure fails it.
func (a *application) startupTasks(ctx context.Context, emitter wideevent.Emitter, bootstrapAdminKey string, bound time.Duration) error {
	maintained := false // once: one that pauses the server, run again, may do so for ever; its schedule runs it
	for {
		if err := a.leader.Await(ctx); err != nil {
			return err
		}
		fenced, release := a.leader.FenceContext(ctx)
		cut, err := withinBound(fenced, bound, func(ctx context.Context) error {
			return bootstrapAdmin(ctx, emitter, a.keys, bootstrapAdminKey)
		})
		if err == nil {
			if !maintained {
				maintained = true
				_, _ = withinBound(fenced, bound, func(ctx context.Context) error {
					maintainFacts(ctx, emitter, a.facts)
					return nil
				})
			}
			cut, err = withinBound(fenced, bound, func(ctx context.Context) error {
				return requestHousekeeping(ctx, emitter, a.housekeeping)
			})
		}
		paused := errors.Is(context.Cause(fenced), leadership.ErrNotLeading)
		release()
		if err == nil || !cut && !paused || ctx.Err() != nil {
			return err
		}
	}
}

// stopped is nil when err came from the server's stop, else err.
func stopped(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil //nolint:nilerr // the server stops: not a failure of its start
	}
	return err
}

// Close ends the sockets of the application, if the server led (drainer's socketCloser).
func (f *front) Close(ctx context.Context) error {
	running := f.current.Load()
	if running == nil {
		return nil
	}
	sockets := socketClosers{running.engine, running.logStreams, running.agentSockets}
	if f.standbys {
		return atOnce(sockets).Close(ctx)
	}
	return sockets.Close(ctx)
}

// close releases, once everything stopped, the pool, then the leadership (the database releases
// the lock with its session, so no write of this process follows it, B81), then the data
// directory's lock.
func (f *front) close() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.pool != nil {
		f.pool.Close()
	}
	if f.leader != nil {
		f.leader.Close()
	}
	if copies := f.replicas.Load(); copies != nil {
		copies.release() // the leadership confirms no more
	}
	if f.dataLock != nil {
		// the process ends; the lock goes at once, a forked child's copy of its descriptor or not
		if err := f.release(f.dataLock); err != nil {
			we := wideevent.Begin(f.emitter, "shutdown.data_lock")
			we.Err("data_lock.unlock_error", err).Bool("degraded", true).
				String("data_lock.fallback", "the lock goes with the process's end").Success() // LOG-002
			we.Emit()
		}
	}
}

// writeJSON writes body as JSON with status.
func writeJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body) // the client went; nothing is left to tell it
}

// ping is readiness's check of the database: a server that does not lead opens no session for
// it (B81), and the check "leadership" says why it is not ready.
func (a *application) ping(ctx context.Context) error {
	if err := a.leader.Available(); err != nil {
		return err
	}
	return a.pool.Ping(ctx)
}

// settledInstallation is the id the server leads under. Without standbys the data directory's
// file decides; with them every server has a directory of its own and the database's row decides
// (B160): an empty directory takes its id, a directory of another installation refuses the start.
func settledInstallation(ctx context.Context, values *configuration, emitter wideevent.Emitter) (uuid.UUID, error) {
	directory := values.execution.dataDirectory
	if !values.standbys {
		return installationOf(directory, emitter)
	}
	held, err := datadir.Lookup(directory, installationFile)
	if err != nil {
		return uuid.Nil, err
	}
	candidate := held
	if candidate == uuid.Nil {
		candidate = uuid.New()
	}
	installation, err := leadership.Installation(ctx, &leadership.SettleOptions{
		DatabaseURL: values.databaseURL, Candidate: candidate, Migrate: database.MigrateSession,
		Repository: repository.NewLeadershipRepository(), Emitter: emitter, Held: held,
	})
	if err != nil {
		return uuid.Nil, err
	}
	return keepInstallation(directory, installation, emitter)
}

// leadershipHooks are what the server does with its leadership (leadership.Hooks).
func (a *application) leadershipHooks() leadership.Hooks {
	return leadership.Hooks{
		Pause: a.pause, Establish: a.establish, Led: a.agents.Leading,
		Withdrawn: a.agents.Paused, Restored: a.agents.Restored,
	}
}

// establish runs each time the server takes or resumes its leadership, after the leadership was
// confirmed and before anything is dispatched, appended to a log or answered to an agent.
func (a *application) establish(ctx context.Context) error {
	// S4: service.TakeOverLogs goes here, before the dispatcher unpauses. Nothing here may read a
	// file a former leader wrote.
	if err := a.catchUp.atTheRaise(ctx); err != nil {
		return err
	}
	return a.dispatcher.Resume(ctx)
}

// pause is the application's side of a pause (B81): the pool's idle sessions go at once and the
// others when they are handed back (the leader admits none meanwhile), and the dispatcher starts
// nothing. Sockets, log streams and running sandboxes stay.
func (a *application) pause() {
	a.pool.Reset()
	a.dispatcher.Pause()
}
