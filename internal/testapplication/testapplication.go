// Package testapplication wires builder for the tests of its layers (TST-012) as cmd/server
// wires it, on a test's own database, served by an httptest server with the engine running: the
// controllers and the router are tested through HTTP and the socket, the services and the
// repositories on a real PostgreSQL (TST-002).
package testapplication

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/google/uuid"
	authginadapter "github.com/govengers/auth/ginadapter"
	"github.com/govengers/auth/seal"
	"github.com/govengers/jobs"
	jobsauth "github.com/govengers/jobs/authadapter"
	jobspostgres "github.com/govengers/jobs/postgresadapter"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/client"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/prometheusadapter"
	"github.com/govengers/postgrestest"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/testdatabase"
	"github.com/govengers/builder/pkg/apiclient"
)

// AdminKey is the bootstrap admin key of every test application.
const AdminKey = "test-admin-key-0123456789abcdefghijklmnop"

// Application is builder wired on a test's database and served.
type Application struct {
	bounds   *boundWatch
	Pool     *pgxpool.Pool
	Engine   *livewire.Engine
	Registry *livewire.Registry
	Handler  http.Handler
	Server   *httptest.Server
	Events   *Events
	Keys     *service.KeyService
	Projects *service.ProjectService
	Runs     *service.RunService
	Audit    *postgresadapter.AuditStore
	Figures  *service.FiguresService
	Facts    *service.FactService
	Insights *service.InsightsService
	// UnitViews reads a run's units.
	UnitViews *service.RunUnitViewService
	// Execution is the git remote, the executor on fake Sandboxes and the log stream; its
	// Dispatcher runs.
	Execution *Execution
	// Identities sign a browser in with a key and hold its session (docs/ui.md).
	Identities *authentication.Authentication
	// Leader leads the database of an application of NewLeading; nil for the others.
	Leader *leadership.Leader
	// Agents is the agent hub, AgentSockets its socket (B82).
	Agents       *service.AgentHub
	AgentSockets *controller.AgentSocketController
	// AgentMetrics is the hub's registry.
	AgentMetrics *prometheus.Registry

	stop func() // stops what run started, once
}

// Stop stops the application as the end of the test does, once: the server, the engine, the
// dispatcher and the leadership, then a leading application's pool and its lock (a server that
// ended, for a test that starts another on its database and data directory).
func (a *Application) Stop() {
	a.stop()
}

// Repositories are the repositories of a test that tests them on their own.
type Repositories struct {
	RunBlobs     *repository.RunBlobRepository
	Keys         *repository.KeyRepository
	Projects     *repository.ProjectRepository
	Runs         *repository.RunRepository
	Housekeeping *repository.HousekeepingRepository
	Jobs         *jobspostgres.Store
	Facts        *repository.FactRepository
	Rollups      *repository.RollupRepository
	Agents       *repository.AgentRepository
	Audit        *postgresadapter.AuditStore
}

// NewRepositories builds the repositories on a test's own database.
func NewRepositories(t *testing.T, database *postgrestest.Server) (*Repositories, *pgxpool.Pool) {
	t.Helper()
	pool, _ := watchedPool(t, testdatabase.Pool(t, database))
	return newRepositories(t, pool), pool
}

func newRepositories(t *testing.T, pool *pgxpool.Pool) *Repositories {
	t.Helper()
	audit, err := postgresadapter.NewAuditStore(&postgresadapter.AuditStoreOptions{Pool: pool})
	require.NoError(t, err)
	keys, err := repository.NewKeyRepository(&repository.KeyRepositoryOptions{Pool: pool, Auditor: audit})
	require.NoError(t, err)
	projects, err := repository.NewProjectRepository(&repository.ProjectRepositoryOptions{Pool: pool, Auditor: audit})
	require.NoError(t, err)
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: pool, Auditor: audit})
	require.NoError(t, err)
	facts, err := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	rollups, err := repository.NewRollupRepository(&repository.RollupRepositoryOptions{Pool: pool})
	require.NoError(t, err)
	jobStore, err := jobspostgres.New(&jobspostgres.Options{Pool: pool, Propagators: []jobs.Propagator{jobsauth.Identity()}})
	require.NoError(t, err)
	housekeeping, err := repository.NewHousekeepingRepository(&repository.HousekeepingRepositoryOptions{Pool: pool, Auditor: audit, JobStore: jobStore})
	require.NoError(t, err)
	agents, err := repository.NewAgentRepository(&repository.AgentRepositoryOptions{Pool: pool, Auditor: audit})
	require.NoError(t, err)
	runBlobs, err := repository.NewRunBlobRepository(&repository.RunBlobRepositoryOptions{Pool: pool, Auditor: audit})
	require.NoError(t, err)
	return &Repositories{RunBlobs: runBlobs, Keys: keys, Projects: projects, Runs: runs, Housekeeping: housekeeping, Jobs: jobStore, Facts: facts, Rollups: rollups, Agents: agents, Audit: audit}
}

// Option changes the router of a test application.
type Option func(options *server.Options)

// New wires and serves builder on a test's own database with the bootstrap admin key stored;
// the server, the engine, the dispatcher and the sockets stop after the test.
func New(t *testing.T, database *postgrestest.Server, changes ...Option) *Application {
	t.Helper()
	return NewWithExecution(t, database, ExecutionOptions{}, changes...)
}

// NewWithExecution is New with the execution configured.
func NewWithExecution(t *testing.T, database *postgrestest.Server, options ExecutionOptions, changes ...Option) *Application {
	t.Helper()
	pool, bounds := watchedPool(t, testdatabase.Pool(t, testdatabase.Maintained(database)))
	return build(t, foundation{pool: pool, bounds: bounds, events: &Events{}}, options, changes...)
}

// foundation is what an application is built on: its pool, the leader that leads its database (nil
// for none) and the events it records.
type foundation struct {
	pool   *pgxpool.Pool
	leader *leadership.Leader
	events *Events
	bounds *boundWatch // what holds the pool's statements to a bound
}

// SealKeys is the test server's SEAL_KEYS: one key, so the API seals and opens origin secrets as
// a deployed server does (B110, B116).
const SealKeys = "test:MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="

func newSecrets(t *testing.T) *service.OriginSecrets {
	t.Helper()
	keys, err := seal.ParseKeys(SealKeys)
	require.NoError(t, err)
	sealer, err := seal.New(&seal.Options{Keys: keys})
	require.NoError(t, err)
	return service.NewOriginSecrets(sealer)
}

// build wires and serves builder on the foundation; a leader leads it as the server's does.
func build(t *testing.T, base foundation, options ExecutionOptions, changes ...Option) *Application {
	t.Helper()
	pool, leader := base.pool, base.leader
	repositories := newRepositories(t, pool)
	application := &Application{Pool: pool, bounds: base.bounds, Events: base.events, Audit: repositories.Audit, Leader: leader}
	var err error
	application.Keys, err = service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	application.Projects, err = service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects, Secrets: newSecrets(t)})
	require.NoError(t, err)
	prepared := newRemote(t, options)
	application.Runs, err = service.NewRunService(&service.RunServiceOptions{
		RunRepository: repositories.Runs, Pins: prepared.Remote, Trees: trees(options, prepared.Remote), TreeBounds: treeBounds(options),
		CountTimeout: options.CountTimeout, ServerVersion: "test", Units: cancellerOf(options.AgentUnits), ServerExecutes: options.ServerExecutes || options.RefuseFiles,
	})
	require.NoError(t, err)
	application.newRecords(t, repositories, prepared.registerer(options), cmp.Or(options.TimeZone, time.UTC))
	require.NoError(t, application.Keys.EnsureBootstrapAdmin(t.Context(), AdminKey))
	served := httptest.NewUnstartedServer(nil) // its address is known before it serves: single sign-on's external URL
	identities, err := authentication.New(&authentication.Options{
		KeyService: application.Keys, Observer: authginadapter.Observe, InsecureCookie: true, RefreshInterval: options.SessionRefresh, MaximumSessionAge: options.SessionAge,
		SingleSignOn: singleSignOnAt(options.SingleSignOn, "http://"+served.Listener.Addr().String()),
	})
	require.NoError(t, err)
	application.Identities = identities
	application.newAgents(t, repositories, options) // before the dispatcher: EXECUTION=agent dispatches on the hub
	application.Execution = newExecution(t, application, repositories, options, prepared)
	application.Engine = newEngine(t, application, identities)
	identities.AttachSockets(application.Engine)
	application.Registry = application.Engine.Registry()
	probes, err := health.New(&health.Options{Checks: map[string]health.Check{"database": pool.Ping}})
	require.NoError(t, err)
	routerOptions := &server.Options{
		Engine: application.Engine, Authentication: identities, Emitter: application.Events, Metrics: telemetry.NewRegistry(), Health: probes, Version: "test",
		Public: func(router gin.IRouter) {
			application.Execution.Git.Register(router)
			application.Execution.AgentObjects.Register(router)
			application.Execution.AgentBlobs.Register(router)
		}, Agents: application.AgentSockets.Register, Authenticated: application.Execution.LogStream.Register,
	}
	if leader != nil {
		routerOptions.Available, routerOptions.Fence = leader.Available, leader.FenceContext
	}
	for _, change := range changes {
		change(routerOptions)
	}
	router, err := server.NewRouter(routerOptions)
	require.NoError(t, err)
	application.Handler = router
	served.Config.Handler = router
	served.Start()
	application.Server = served
	run(t, application, !options.Idle)
	return application
}

// singleSignOnAt is options with the address the application is served at, nil for none.
func singleSignOnAt(options *authentication.SingleSignOnOptions, externalURL string) *authentication.SingleSignOnOptions {
	if options == nil {
		return nil
	}
	served := *options
	served.ExternalURL = externalURL
	return &served
}

// newRecords builds the services of the fact records (B41), their rollups (B118) and the live
// figures (B43), in the days of zone, with their metrics on metrics, and keeps the fact partitions
// of today and the days ahead.
func (a *Application) newRecords(t *testing.T, repositories *Repositories, metrics prometheus.Registerer, zone *time.Location) {
	t.Helper()
	var err error
	a.Facts, err = service.NewFactService(&service.FactServiceOptions{
		FactRepository: repositories.Facts, Emitter: a.Events, RetentionDays: 30, RollupRepository: repositories.Rollups, TimeZone: zone,
		Registerer: metrics, Namespace: server.Namespace,
	})
	require.NoError(t, err)
	a.Insights, err = service.NewInsightsService(&service.InsightsServiceOptions{RollupRepository: repositories.Rollups, TimeZone: zone})
	require.NoError(t, err)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: a.Pool})
	require.NoError(t, err)
	a.UnitViews, err = service.NewRunUnitViewService(&service.RunUnitViewServiceOptions{RunRepository: repositories.Runs, RunUnitRepository: units})
	require.NoError(t, err)
	_, err = a.Facts.Maintain(t.Context())
	require.NoError(t, err)
	a.Figures, err = service.NewFiguresService(&service.FiguresServiceOptions{
		RunRepository: repositories.Runs, Emitter: a.Events, TimeZone: zone,
		Slots: func() (int, int) { return a.Execution.Dispatcher.Slots() }, // read after the dispatcher exists
	})
	require.NoError(t, err)
}

func newEngine(t *testing.T, application *Application, identities *authentication.Authentication) *livewire.Engine {
	t.Helper()
	pool := application.Pool
	metrics, err := prometheusadapter.New(&prometheusadapter.Options{Registerer: telemetry.NewRegistry(), Namespace: server.Namespace})
	require.NoError(t, err)
	var commitWaits controller.CommitWaits
	if application.Execution.Origins != nil {
		commitWaits = application.Execution.Origins
	}
	registry, err := controller.NewRegistry(&controller.RegistryOptions{
		CommitWaits:    commitWaits,
		ProjectService: application.Projects, RunService: application.Runs, KeyService: application.Keys, FiguresService: application.Figures, InsightsService: application.Insights, AgentHub: application.Agents,
		RunUnitViewService:  application.UnitViews,
		HousekeepingService: application.Execution.Housekeeping,
		Observer:            server.NewObserver(metrics, identities.KeyRevoked), StartUnit: server.NewUnitStarter(application.Events, application.fenceContext()),
	})
	require.NoError(t, err)
	livewireTransactor, transactorError := postgresadapter.NewTransactor(&postgresadapter.TransactorOptions{Pool: pool})
	transactor := database.NewTransactor(livewireTransactor)
	filters, filtersError := postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: pool})
	idempotency, idempotencyError := postgresadapter.NewIdempotencyStore(&postgresadapter.IdempotencyStoreOptions{Pool: pool})
	listener, listenerError := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: application.listen(),
	})
	require.NoError(t, errors.Join(transactorError, filtersError, idempotencyError, listenerError))
	engine, err := livewire.NewEngine(&livewire.EngineOptions{
		Registry: registry, ChangeFeed: application.Figures.Feed(application.Agents.Feed(application.feed(listener))), IdentitySource: identities, Transactor: transactor,
		FilterStore: database.NewFilterStore(filters), IdempotencyStore: idempotency, AuditStore: application.Audit, SameHostOnly: true,
	})
	require.NoError(t, err)
	return engine
}

// run runs the engine until the test ends, then closes the server and the engine's sockets.
func run(t *testing.T, application *Application, dispatching bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	stopped := make(chan error, 1)
	dispatched := make(chan error, 1)
	go func() { stopped <- application.Engine.Run(ctx) }()
	led := make(chan error, 1)
	if application.Leader != nil {
		hooks := leadership.Hooks{Pause: application.Pool.Reset}
		if dispatching { // an idle dispatcher has no goroutine to establish on
			hooks = leadership.Hooks{Pause: func() {
				application.Pool.Reset()
				application.Execution.Dispatcher.Pause()
			}, Establish: application.Execution.Dispatcher.Resume, Led: application.Agents.Leading}
		}
		hooks.Withdrawn, hooks.Restored = application.Agents.Paused, application.Agents.Restored
		go func() { led <- application.Leader.Run(ctx, hooks) }()
	} else {
		led <- nil
	}
	hubbed := make(chan error, 1)
	go func() { hubbed <- application.Agents.Run(ctx) }()
	figured, recorded := make(chan error, 1), make(chan error, 1)
	go func() { figured <- application.whileLeading(ctx, application.Figures.Run) }()
	go func() { recorded <- application.whileLeading(ctx, application.Facts.Run) }()
	if dispatching {
		go func() { dispatched <- application.Execution.Dispatcher.Run(ctx) }()
	} else {
		dispatched <- nil
	}
	application.stop = sync.OnceFunc(func() {
		require.NoError(t, application.Engine.Close(context.Background()))
		require.NoError(t, application.Execution.LogStream.Close(context.Background()))
		require.NoError(t, application.AgentSockets.Close(context.Background()))
		application.Server.Close()
		cancel()
		require.NoError(t, <-stopped)
		require.NoError(t, <-dispatched)
		require.NoError(t, <-led)
		require.NoError(t, <-figured)
		require.NoError(t, <-recorded)
		require.NoError(t, <-hubbed)
	})
	t.Cleanup(application.stop)
}

// listen connects a change feed's session as the server does: through its leader.
func (a *Application) listen() func(ctx context.Context) (*pgx.Conn, error) {
	if a.Leader != nil {
		return a.Leader.Listener(a.Pool)
	}
	return func(ctx context.Context) (*pgx.Conn, error) {
		return pgx.ConnectConfig(ctx, a.Pool.Config().ConnConfig.Copy())
	}
}

// feed is the change feed as the application's server follows it: while its leader leads.
func (a *Application) feed(feed livewire.ChangeFeed) livewire.ChangeFeed {
	if a.Leader == nil {
		return feed
	}
	return a.Leader.Feed(feed)
}

// whileLeading runs work as the server runs the figures and the facts: while its leader leads,
// or all along without one.
func (a *Application) whileLeading(ctx context.Context, work func(ctx context.Context) error) error {
	if a.Leader == nil {
		return work(ctx)
	}
	return a.Leader.WhileLeading(ctx, work)
}

// fenceContext is the leader's FenceContext, or none.
func (a *Application) fenceContext() func(ctx context.Context) (context.Context, context.CancelFunc) {
	if a.Leader == nil {
		return nil
	}
	return a.Leader.FenceContext
}

// leadership is the executor's Leadership: the leader, or none.
func (a *Application) leadership() service.Leadership {
	if a.Leader == nil {
		return nil
	}
	return a.Leader
}

// LeadingOptions configure NewLeading: URL is the database, Events receives the leader's wide
// events and the application's, Wait the leader's wait before an attempt to resume (nil: its
// backoff), BeforeStatement, when set, hears of every statement of the pool's sessions before it
// is sent, and WrapDial wraps the pool's dialer.
type LeadingOptions struct {
	URL             string
	Events          *Events
	Wait            func(ctx context.Context, attempt int) error
	BeforeStatement func(connection *pgx.Conn, statement string)
	// WrapDial, when set, wraps the pool's dialer: a test's controlled connections.
	WrapDial  func(dial pgconn.DialFunc) pgconn.DialFunc
	Execution ExecutionOptions
	// Registry, when set, takes the leadership's metrics.
	Registry *prometheus.Registry
	// Installation is the installation the server leads, one of its own when zero; a restart
	// keeps it.
	Installation uuid.UUID
}

// NewLeading is NewWithExecution on a database led as the server leads it (B81): a leader of a
// new installation acquires it (migrating it), and its pool admits sessions only while it leads.
func NewLeading(t *testing.T, options LeadingOptions) *Application {
	t.Helper()
	installation := options.Installation
	if installation == uuid.Nil {
		installation = uuid.New()
	}
	leading := &leadership.Options{
		DatabaseURL: options.URL, Installation: installation, Migrate: database.MigrateSession, Repository: repository.NewLeadershipRepository(),
		Emitter: options.Events, Metrics: options.metrics(t), Wait: options.Wait,
	}
	if options.Execution.AgentStandbys {
		// As the server: one STANDBYS wires the hub and the leader, whose confirmations are
		// commits then (B162), and whose sessions must wait for the second instance.
		options.URL += "&synchronous_commit=on"
		leading.DatabaseURL, leading.Standbys, leading.Release, leading.Address = options.URL, true, "test", "example.com:8080"
	}
	leader, err := leadership.New(leading)
	require.NoError(t, err)
	require.NoError(t, leader.Acquire(t.Context()))
	t.Cleanup(leader.Close) // after the pool's close and the application's stop, which run first
	configuration, err := database.PoolConfig(options.URL, 8, leader)
	require.NoError(t, err)
	bounds := watch(t, configuration)
	if options.BeforeStatement != nil {
		configuration.ConnConfig.Tracer = observingTracer{tracer: bounds, before: options.BeforeStatement}
	}
	leader.ConfigurePool(configuration)
	if options.WrapDial != nil { // outermost: the test's connection is the one pgx holds
		configuration.ConnConfig.DialFunc = options.WrapDial(configuration.ConnConfig.DialFunc)
	}
	pool, err := database.Open(t.Context(), configuration)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	application := build(t, foundation{pool: pool, leader: leader, events: options.Events, bounds: bounds}, options.Execution)
	stopRun := application.stop
	application.stop = sync.OnceFunc(func() {
		stopRun()
		pool.Close()
		leader.Close()
	})
	t.Cleanup(application.stop)
	require.NoError(t, leader.Await(t.Context()), "the leadership is established")
	return application
}

// metrics are the leadership's metrics of a leading application: the options' registry, or one
// of the application's own.
func (o LeadingOptions) metrics(t *testing.T) *leadership.Metrics {
	t.Helper()
	registry := o.Registry
	if registry == nil {
		registry = prometheus.NewRegistry()
	}
	created, err := leadership.NewMetrics(registry, server.Namespace)
	require.NoError(t, err)
	return created
}

// observingTracer tells a test of every statement before it is sent.
type observingTracer struct {
	tracer
	before func(connection *pgx.Conn, statement string)
}

func (t observingTracer) TraceQueryStart(ctx context.Context, connection *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	t.before(connection, data.SQL)
	return t.tracer.TraceQueryStart(ctx, connection, data)
}

// BaseURL is the API's base URL on the test server.
func (a *Application) BaseURL() string { return a.Server.URL + controller.BasePath }

// Client is the generated Go client with the key.
func (a *Application) Client(t *testing.T, key string) *apiclient.Client {
	t.Helper()
	created, err := apiclient.New(&client.Options{BaseURL: a.BaseURL(), APIKey: key, HTTP: a.Server.Client()})
	require.NoError(t, err)
	return created
}

// IssueKey issues a key of the role as the admin and answers its id and secret.
func (a *Application) IssueKey(t *testing.T, name string, role model.Role) (uuid.UUID, string) {
	t.Helper()
	issued, err := a.Keys.Create(t.Context(), model.NewAPIKey{Name: name, Role: role})
	require.NoError(t, err)
	return issued.ID, issued.Secret
}

// NoonZone is a zone in whose day now lies near noon: a fixed offset of whole hours from UTC, so a
// test that counts today's runs on the real clock meets no midnight within its few seconds. The
// e2e suite's noonZone (test/e2e/stages_test.go) does the same arithmetic for an IANA name. Its
// name, "noon+5" for five hours east of UTC, is text only: no POSIX TZ string reads it.
func NoonZone(now time.Time) *time.Location {
	offset := 12 - now.UTC().Hour() // -11 to +12 hours
	return time.FixedZone(fmt.Sprintf("noon%+d", offset), offset*int(time.Hour/time.Second))
}

// cancellerOf is a units source as the cancel asks it, nil without one.
func cancellerOf(units service.UnitsSource) service.UnitsCanceller {
	if units == nil {
		return nil
	}
	return units
}
