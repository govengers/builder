// Package testapplication wires builder for the tests of its layers (TST-012) as cmd/server
// wires it, on a test's own database, served by an httptest server with the engine running: the
// controllers and the router are tested through HTTP and the socket, the services and the
// repositories on a real PostgreSQL (TST-002).
package testapplication

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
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
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/controller"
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
	// Execution is the git remote, the executor on fake Sandboxes and the log stream; its
	// Dispatcher runs.
	Execution *Execution
}

// Repositories are the repositories of a test that tests them on their own.
type Repositories struct {
	Keys         *repository.KeyRepository
	Projects     *repository.ProjectRepository
	Runs         *repository.RunRepository
	Housekeeping *repository.HousekeepingRepository
	Jobs         *jobspostgres.Store
	Facts        *repository.FactRepository
	Audit        *postgresadapter.AuditStore
}

// NewRepositories builds the repositories on a test's own database.
func NewRepositories(t *testing.T, database *postgrestest.Server) (*Repositories, *pgxpool.Pool) {
	t.Helper()
	pool := testdatabase.Pool(t, database)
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
	jobStore, err := jobspostgres.New(&jobspostgres.Options{Pool: pool, Propagators: []jobs.Propagator{jobsauth.Identity()}})
	require.NoError(t, err)
	housekeeping, err := repository.NewHousekeepingRepository(&repository.HousekeepingRepositoryOptions{Pool: pool, Auditor: audit, JobStore: jobStore})
	require.NoError(t, err)
	return &Repositories{Keys: keys, Projects: projects, Runs: runs, Housekeeping: housekeeping, Jobs: jobStore, Facts: facts, Audit: audit}, pool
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
	repositories, pool := NewRepositories(t, database)
	application := &Application{Pool: pool, Events: &Events{}, Audit: repositories.Audit}
	var err error
	application.Keys, err = service.NewKeyService(&service.KeyServiceOptions{KeyRepository: repositories.Keys})
	require.NoError(t, err)
	application.Projects, err = service.NewProjectService(&service.ProjectServiceOptions{ProjectRepository: repositories.Projects})
	require.NoError(t, err)
	prepared := newRemote(t, options)
	application.Runs, err = service.NewRunService(&service.RunServiceOptions{
		RunRepository: repositories.Runs, Pins: prepared.Remote, Trees: trees(options, prepared.Remote), TreeBounds: treeBounds(options),
		CountTimeout: options.CountTimeout, ServerVersion: "test",
	})
	require.NoError(t, err)
	application.Facts, err = service.NewFactService(&service.FactServiceOptions{FactRepository: repositories.Facts, Emitter: application.Events, RetentionDays: 30})
	require.NoError(t, err)
	_, err = application.Facts.Maintain(t.Context())
	require.NoError(t, err)
	application.Figures, err = service.NewFiguresService(&service.FiguresServiceOptions{
		RunRepository: repositories.Runs, Emitter: application.Events, TimeZone: time.UTC,
		Slots: func() (int, int) { return application.Execution.Dispatcher.Slots() }, // read after the dispatcher exists
	})
	require.NoError(t, err)
	require.NoError(t, application.Keys.EnsureBootstrapAdmin(t.Context(), AdminKey))
	identities, err := authentication.New(&authentication.Options{KeyService: application.Keys})
	require.NoError(t, err)
	application.Execution = newExecution(t, application, repositories, options, prepared)
	application.Engine = newEngine(t, application, identities)
	application.Registry = application.Engine.Registry()
	probes, err := health.New(&health.Options{Checks: map[string]health.Check{"database": pool.Ping}})
	require.NoError(t, err)
	routerOptions := &server.Options{
		Engine: application.Engine, Authentication: identities, Emitter: application.Events, Metrics: telemetry.NewRegistry(), Health: probes, Version: "test",
		Public: application.Execution.Git.Register, Authenticated: application.Execution.LogStream.Register,
	}
	for _, change := range changes {
		change(routerOptions)
	}
	router, err := server.NewRouter(routerOptions)
	require.NoError(t, err)
	application.Handler = router
	application.Server = httptest.NewServer(router)
	run(t, application, !options.Idle)
	return application
}

func newEngine(t *testing.T, application *Application, identities *authentication.Authentication) *livewire.Engine {
	t.Helper()
	pool := application.Pool
	metrics, err := prometheusadapter.New(&prometheusadapter.Options{Registerer: telemetry.NewRegistry(), Namespace: server.Namespace})
	require.NoError(t, err)
	registry, err := controller.NewRegistry(&controller.RegistryOptions{
		ProjectService: application.Projects, RunService: application.Runs, KeyService: application.Keys, FiguresService: application.Figures,
		HousekeepingService: application.Execution.Housekeeping,
		Observer:            server.NewObserver(metrics), StartUnit: server.NewUnitStarter(application.Events),
	})
	require.NoError(t, err)
	transactor, transactorError := postgresadapter.NewTransactor(&postgresadapter.TransactorOptions{Pool: pool})
	filters, filtersError := postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: pool})
	idempotency, idempotencyError := postgresadapter.NewIdempotencyStore(&postgresadapter.IdempotencyStoreOptions{Pool: pool})
	listener, listenerError := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, pool.Config().ConnConfig.Copy())
		},
	})
	require.NoError(t, errors.Join(transactorError, filtersError, idempotencyError, listenerError))
	engine, err := livewire.NewEngine(&livewire.EngineOptions{
		Registry: registry, ChangeFeed: application.Figures.Feed(listener), IdentitySource: identities, Transactor: transactor,
		FilterStore: filters, IdempotencyStore: idempotency, AuditStore: application.Audit, SameHostOnly: true,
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
	figured, recorded := make(chan error, 1), make(chan error, 1)
	go func() { figured <- application.Figures.Run(ctx) }()
	go func() { recorded <- application.Facts.Run(ctx) }()
	if dispatching {
		go func() { dispatched <- application.Execution.Dispatcher.Run(ctx) }()
	} else {
		dispatched <- nil
	}
	t.Cleanup(func() {
		require.NoError(t, application.Engine.Close(context.Background()))
		require.NoError(t, application.Execution.LogStream.Close(context.Background()))
		application.Server.Close()
		cancel()
		require.NoError(t, <-stopped)
		require.NoError(t, <-dispatched)
		require.NoError(t, <-figured)
		require.NoError(t, <-recorded)
	})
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
