// Command server is builder's orchestrator (docs/design.md, "Parts"): in M1 the API of projects,
// runs and API keys, served as REST and as a live WebSocket (design B40), on PostgreSQL; the git
// remote that takes a run's snapshot (B10); and the executor that runs it in a sandbox container
// and streams its log (B20, B72).
//
//	DATABASE_URL=postgres://... BOOTSTRAP_ADMIN_KEY=$(openssl rand -base64 32) go run ./cmd/server
//	curl -H "Authorization: Bearer $BOOTSTRAP_ADMIN_KEY" localhost:8080/api/v1/projects
//	curl localhost:9090/metrics
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata" // TIME_ZONE in the Alpine runtime image, which has no zone files (the compose job runs Europe/Berlin)

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	authginadapter "github.com/govengers/auth/ginadapter"
	"github.com/govengers/config/v2"
	"github.com/govengers/jobs"
	jobsauth "github.com/govengers/jobs/authadapter"
	jobspostgres "github.com/govengers/jobs/postgresadapter"
	jobsprometheus "github.com/govengers/jobs/prometheusadapter"
	"github.com/govengers/jobs/wideeventadapter"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/prometheusadapter"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/authentication"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leaderaddress"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
	"github.com/govengers/builder/internal/units"
)

// version is set at build time with -ldflags "-X main.version=<version>" (DEP-005).
var version = "dev"

// The bounds of the shutdown (LAY-003): from SIGTERM to exit at most shutdownLimit, below a 30 s
// termination grace period. The API waits the readiness delay, at most maximumReadinessDelay,
// then drains within what is left; the job worker drains side by side from SIGTERM.
const (
	shutdownLimit         = 25 * time.Second
	maximumReadinessDelay = 10 * time.Second
	workerDrainTimeout    = 20 * time.Second
	// maximumConnections bounds DATABASE_MAXIMUM_CONNECTIONS, far below PostgreSQL's limits.
	maximumConnections = 1000
	maintenanceWorker  = 1
	// maintenancePoll is how often the idle maintenance queue looks for due jobs: govengers/jobs
	// polls an idle queue (docs/dependencies.md), so the one queue that polls polls rarely.
	maintenancePoll = time.Minute
)

// configuration is every value the server reads from the environment (CFG-001); deployment.md
// lists them.
type configuration struct {
	databaseURL        string
	maximumConnections int
	listenAddress      string
	metricsAddress     string
	// replicaAddress is where the routes between replicas listen, with standbys only (B166).
	replicaAddress        string
	bootstrapAdminKey     string
	allowedOrigins        []string
	developmentLogs       bool
	readinessDelaySeconds int
	insecureSessionCookie bool
	singleSignOn          singleSignOnConfiguration
	// agentGraceSeconds is B85's grace, at least minimumAgentGraceSeconds, or
	// minimumStandbyGraceSeconds with standbys.
	agentGraceSeconds int
	// standbys says that other servers wait to take over (B85).
	standbys bool
	// podAddress is where the other servers reach this one (POD_ADDRESS), "" when not known.
	podAddress string
	// leaderService is the cluster's Service whose address the leader writes (LEADER_SERVICE, B164),
	// "" for none; podNamespace is its namespace and this pod's.
	leaderService string
	podNamespace  string
	// clusterAPI reaches the cluster's API, for leaderService alone.
	clusterAPI   func() (*leaderaddress.API, error)
	execution    executionConfiguration
	figures      figuresConfiguration
	housekeeping housekeepingConfiguration
	origin       originConfiguration
}

// figuresConfiguration is what the live figures and the fact records read (docs/deployment.md).
type figuresConfiguration struct {
	timeZoneName      string
	timeZone          *time.Location
	factRetentionDays int
}

// minimumAgentGraceSeconds is B85's lower bound of AGENT_GRACE_SECONDS: below it an agent may
// still run a run the leader gave away.
const minimumAgentGraceSeconds = 75

// overflowingGraceSeconds is above every AGENT_GRACE_SECONDS a duration holds with the hour a
// grace may still be added to.
const overflowingGraceSeconds = int((math.MaxInt64 - int64(time.Hour)) / int64(time.Second))

// minimumStandbyGraceSeconds and maximumStandbyGraceSeconds bound it with STANDBYS (B85): the
// agents fence 30 s before the grace; their fence must outlast a database's failover, and those
// 30 s must hold their clocks' drift over it.
const (
	minimumStandbyGraceSeconds = 150
	maximumStandbyGraceSeconds = protocol.MaximumStandbyGraceSeconds
)

// maximumFactRetentionDays bounds FACT_RETENTION_DAYS: ten years of daily partitions.
const maximumFactRetentionDays = 3650

// executionConfiguration is what the git remote and the executor read (docs/deployment.md).
type executionConfiguration struct {
	dataDirectory string
	dockerProgram string
	// dockerEngineAPI asks the runtime's Engine API, on the socket the command line's environment
	// names, for an answer lookup's image digest (B74).
	dockerEngineAPI bool
	runsAtOnce      int
	// executionMode is EXECUTION: agent (the agents' hub, B80), the default since W8g, or server
	// (M1's executor, the tests' and a developer's); executionDefaulted says that EXECUTION was not
	// set, so the default decided (said at the start: a host that left it unset changed with W8g).
	executionMode             string
	affinity                  bool
	executionDefaulted        bool
	sandboxCPUs               int
	sandboxMemoryMebibytes    int
	sandboxProcesses          int
	sandboxTmpfsMebibytes     int
	packMaximumMebibytes      int
	workspaceMaximumMebibytes int
	workspaceMaximumFiles     int
	waitingDeadlineSeconds    int
	blobDiskFloorGibibytes    int
	blobsMaximumGibibytes     int
	answerMaximumAgeHours     int
}

// readinessDelay is READINESS_DELAY_SECONDS as a duration; loadConfiguration bounded it first.
func (c *configuration) readinessDelay() time.Duration {
	return time.Duration(c.readinessDelaySeconds) * time.Second
}

// usage is the server's command line: no argument serves, `probe` checks a running server.
// `limit-exec`, the server's own wrapper of the git processes of a fetch (B111), is not for
// people and reads its own arguments.
const usage = "usage: server [probe]"

func main() {
	if status, handled := process.LimitExecMain(os.Args, os.Stderr); handled {
		os.Exit(status)
	}
	probing, err := parseArguments(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if probing {
		os.Exit(probe(os.Stderr, probeTimeout))
	}
	output, closeOutput, err := run()
	if err != nil {
		_, _ = fmt.Fprintln(output, err)
		exit(1, closeOutput)
	}
	_ = closeOutput() // the queued lines go out within its bound, or the process ends without them
}

// parseArguments answers whether the command line asks for `probe`; anything else than no
// argument or exactly `probe` is a usage error, never a second server.
func parseArguments(arguments []string) (bool, error) {
	switch {
	case len(arguments) == 0:
		return false, nil
	case len(arguments) == 1 && arguments[0] == "probe":
		return true, nil
	default:
		return false, errors.New(usage)
	}
}

// run bootstraps every layer in order (LAY-002) and serves until SIGTERM, or until the server's
// leadership ends (B81). The listeners serve first, as a standby: liveness answers, readiness and
// every other route 503, while the server waits for the data directory's lock and the database's,
// migrates and drains; then the server leads and the router takes over. It answers where the server
// writes, for main to say a failure, and what writes that out.
func run() (output io.Writer, closeOutput func() error, failure error) {
	output, closeOutput = os.Stderr, func() error { return nil }
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	values, err := loadConfiguration(nil)
	if err != nil {
		return output, closeOutput, err
	}
	config.Print()
	gin.SetMode(gin.ReleaseMode)       // gin's route listing is not the service's log
	metrics := telemetry.NewRegistry() // the service's own registry with the runtime collectors (MET-002)
	written, closeWritten, err := newOutput(values.standbys, metrics)
	if err != nil {
		return output, closeOutput, err
	}
	output, closeOutput = written, closeWritten
	emitter, err := newEmitter(values.developmentLogs, output)
	if err != nil {
		return output, closeOutput, err
	}
	if err := reportExecution(emitter, metrics, values.execution); err != nil {
		return output, closeOutput, err
	}
	front, err := newFront(values, emitter, metrics)
	if err != nil {
		return output, closeOutput, err
	}
	front.exit = writtenThen(closeWritten, os.Exit)
	listening, err := bind(ctx, emitter, front.api, front.metrics, front.replicaServer)
	if err != nil {
		return output, closeOutput, err
	}
	return output, closeOutput, serve(ctx, front, values, listening)
}

// loadConfiguration reads and checks the configuration; options nil reads a .env in the
// working directory as well (config.LoadConfig).
func loadConfiguration(options *config.LoadConfigOptions) (*configuration, error) {
	values := &configuration{clusterAPI: leaderaddress.InCluster}
	err := config.LoadConfigWithOptions(append([]config.Value{
		config.String("DATABASE_URL").NotEmpty().Sensitive().Into(&values.databaseURL),
		config.Int("DATABASE_MAXIMUM_CONNECTIONS").Default(20).Into(&values.maximumConnections),
		config.String("LISTEN_ADDRESS").Default(":8080").Into(&values.listenAddress),
		config.String("METRICS_ADDRESS").Default(":9090").Into(&values.metricsAddress), // the internal listener (MET-001)
		config.String("REPLICA_ADDRESS").Default(":8081").Into(&values.replicaAddress), // with STANDBYS; in no Ingress (B166)
		config.String("BOOTSTRAP_ADMIN_KEY").Default("").Sensitive().Into(&values.bootstrapAdminKey),
		config.StringArray("ALLOWED_ORIGINS").Default(nil).Into(&values.allowedOrigins), // sockets and cookie writes from these origins too; empty: the own origin only
		config.Bool("DEVELOPMENT_LOGS").Default(false).Into(&values.developmentLogs),
		config.Int("READINESS_DELAY_SECONDS").Default(5).Into(&values.readinessDelaySeconds),
		// plain HTTP on a host other than localhost only: a browser drops a Secure cookie there
		config.Bool("SESSION_INSECURE_COOKIE").Default(false).Into(&values.insecureSessionCookie),
		config.String("DATA_DIRECTORY").Default("/var/lib/builder").Into(&values.execution.dataDirectory),
		config.String("DOCKER_BINARY").Default("docker").Into(&values.execution.dockerProgram),
		config.Bool("DOCKER_ENGINE_API").Default(false).Into(&values.execution.dockerEngineAPI),
		config.Int("RUNS_AT_ONCE").Default(4).Into(&values.execution.runsAtOnce),
		config.String("EXECUTION").Default("agent").Into(&values.execution.executionMode), // B80, W8g: agent, or server (M1's executor)
		config.Bool("AFFINITY").Default(true).Into(&values.execution.affinity),            // B155
		config.Int("SANDBOX_CPUS").Default(4).Into(&values.execution.sandboxCPUs),
		config.Int("SANDBOX_MEMORY_MEBIBYTES").Default(8192).Into(&values.execution.sandboxMemoryMebibytes),
		config.Int("SANDBOX_PROCESSES").Default(4096).Into(&values.execution.sandboxProcesses),
		config.Int("SANDBOX_TMPFS_MEBIBYTES").Default(4096).Into(&values.execution.sandboxTmpfsMebibytes), // B70; a literal for the deployment check, model.DefaultSandboxTmpfsMebibytes by test
		config.Int("PACK_MAXIMUM_MEBIBYTES").Default(500).Into(&values.execution.packMaximumMebibytes),
		config.Int("WORKSPACE_MAXIMUM_MEBIBYTES").Default(2048).Into(&values.execution.workspaceMaximumMebibytes),
		config.Int("WORKSPACE_MAXIMUM_FILES").Default(200000).Into(&values.execution.workspaceMaximumFiles),
		config.Int("BLOB_DISK_FLOOR_GIBIBYTES").Default(20).Into(&values.execution.blobDiskFloorGibibytes), // B144; model.BlobDiskFloor by test
		config.Int("BLOBS_MAXIMUM_GIBIBYTES").Default(20).Into(&values.execution.blobsMaximumGibibytes),    // B144
		config.Int("WAITING_DEADLINE_SECONDS").Default(600).Into(&values.execution.waitingDeadlineSeconds),
		config.Int("AGENT_GRACE_SECONDS").Default(75).Into(&values.agentGraceSeconds), // B85
		config.Bool("STANDBYS").Default(false).Into(&values.standbys),                 // B85
		config.String("POD_ADDRESS").Default("").Into(&values.podAddress),
		config.String("LEADER_SERVICE").Default("").Into(&values.leaderService),
		config.String("POD_NAMESPACE").Default("").Into(&values.podNamespace),
		config.String("TIME_ZONE").Default("UTC").Into(&values.figures.timeZoneName),           // the day of the live figures (B43)
		config.Int("FACT_RETENTION_DAYS").Default(365).Into(&values.figures.factRetentionDays), // how long the fact records stay (B41)
		config.Int("ANSWER_MAXIMUM_AGE_HOURS").Default(168).Into(&values.execution.answerMaximumAgeHours),
		config.Int("RUN_RETENTION_DAYS").Default(30).Into(&values.housekeeping.retentionDays),
		config.String("HOUSEKEEPING_AT").Default("03:30").Into(&values.housekeeping.at),
		config.Int("CACHE_PROJECT_MAXIMUM_GIBIBYTES").Default(10).Into(&values.housekeeping.cacheProjectMaximumGibibytes),
		config.String("SEAL_KEYS").Default("").Sensitive().Into(&values.origin.sealKeys),                // required once a project holds an origin secret (B116)
		config.StringArray("ORIGIN_ALLOWED_NETWORKS").Default(nil).Into(&values.origin.allowedNetworks), // empty: every public address, no private one (B110)
		config.Int("ORIGIN_FETCH_INTERVAL_SECONDS").Default(10).Into(&values.origin.fetchIntervalSeconds),
		config.Int("ORIGIN_PACK_MAXIMUM_MEBIBYTES").Default(1024).Into(&values.origin.packMaximumMebibytes),
		config.Int("ORIGIN_MAXIMUM_BRANCHES").Default(10000).Into(&values.origin.maximumBranches),
		config.Int("ORIGIN_FETCHES_AT_ONCE").Default(2).Into(&values.origin.fetchesAtOnce),
		config.Int("TRUST_MAXIMUM_COMMITS_PER_BRANCH").Default(50000).Into(&values.origin.trustPerBranch),
		config.Int("TRUST_MAXIMUM_COMMITS").Default(200000).Into(&values.origin.trustPerProject),
		config.Int("ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES").Default(8192).Into(&values.origin.repositoryMaximumMebibytes),
	}, values.singleSignOn.values()...), options)
	if err != nil {
		return nil, err
	}
	_, set := os.LookupEnv("EXECUTION") // the dotenv file, read above, sets the process's environment
	values.execution.executionDefaulted = !set
	if values.maximumConnections < 1 || values.maximumConnections > maximumConnections {
		return nil, fmt.Errorf("DATABASE_MAXIMUM_CONNECTIONS must be 1 to %d", maximumConnections)
	}
	// the seconds against the bound before they become a duration, which a large value overflows
	if values.readinessDelaySeconds < 0 || values.readinessDelaySeconds > int(maximumReadinessDelay/time.Second) {
		return nil, fmt.Errorf("READINESS_DELAY_SECONDS must be 0 to %d: the drain needs the rest of %s", int(maximumReadinessDelay/time.Second), shutdownLimit)
	}
	if values.figures.factRetentionDays < 1 || values.figures.factRetentionDays > maximumFactRetentionDays {
		return nil, fmt.Errorf("FACT_RETENTION_DAYS must be 1 to %d", maximumFactRetentionDays)
	}
	if values.figures.timeZone, err = time.LoadLocation(values.figures.timeZoneName); err != nil {
		return nil, fmt.Errorf("TIME_ZONE %q: %w", values.figures.timeZoneName, err)
	}
	if err := values.validateMagnitudes(); err != nil {
		return nil, err
	}
	if err := cmp.Or(values.validateSections(), values.validateStandbys()); err != nil {
		return nil, err
	}
	return values, values.execution.validate()
}

// The largest size and the longest time a setting may ask for. Far beyond any host, they are what
// keeps the conversions into bytes and durations, and the sums made of those, from overflowing.
const (
	maximumSettingBytes    = 1 << 50 // 1 PiB
	maximumSettingDuration = 100 * 365 * 24 * time.Hour
)

// validateMagnitudes bounds the settings that are converted into bytes or durations, before any of
// them is: an overflow would show once the server leads.
func (c *configuration) validateMagnitudes() error {
	const mebibytes, gibibytes = maximumSettingBytes >> 20, maximumSettingBytes >> 30
	const seconds = int(maximumSettingDuration / time.Second)
	var failures []error
	for _, setting := range []struct {
		name           string
		value, maximum int
	}{
		{"SANDBOX_MEMORY_MEBIBYTES", c.execution.sandboxMemoryMebibytes, mebibytes},
		{"SANDBOX_TMPFS_MEBIBYTES", c.execution.sandboxTmpfsMebibytes, mebibytes},
		{"PACK_MAXIMUM_MEBIBYTES", c.execution.packMaximumMebibytes, mebibytes},
		{"WORKSPACE_MAXIMUM_MEBIBYTES", c.execution.workspaceMaximumMebibytes, mebibytes},
		{"ORIGIN_PACK_MAXIMUM_MEBIBYTES", c.origin.packMaximumMebibytes, mebibytes},
		{"ORIGIN_REPOSITORY_MAXIMUM_MEBIBYTES", c.origin.repositoryMaximumMebibytes, mebibytes},
		{"BLOB_DISK_FLOOR_GIBIBYTES", c.execution.blobDiskFloorGibibytes, gibibytes},
		{"WAITING_DEADLINE_SECONDS", c.execution.waitingDeadlineSeconds, seconds},
		{"ORIGIN_FETCH_INTERVAL_SECONDS", c.origin.fetchIntervalSeconds, seconds},
	} {
		if setting.value > setting.maximum {
			failures = append(failures, fmt.Errorf("%s must be at most %d", setting.name, setting.maximum))
		}
	}
	return errors.Join(failures...)
}

// validateStandbys checks the agents' grace and what STANDBYS needs of the other values.
func (c *configuration) validateStandbys() error {
	if c.agentGraceSeconds > overflowingGraceSeconds { // before it becomes a duration
		return fmt.Errorf("AGENT_GRACE_SECONDS must be at most %d (design B85)", overflowingGraceSeconds)
	}
	if c.agentGraceSeconds < minimumAgentGraceSeconds {
		return fmt.Errorf("AGENT_GRACE_SECONDS must be at least %d (design B85)", minimumAgentGraceSeconds)
	}
	if c.standbys && (c.agentGraceSeconds < minimumStandbyGraceSeconds || c.agentGraceSeconds > maximumStandbyGraceSeconds) {
		return fmt.Errorf("AGENT_GRACE_SECONDS must be %d to %d with STANDBYS (design B85)", minimumStandbyGraceSeconds, maximumStandbyGraceSeconds)
	}
	if c.standbys && c.podAddress == "" {
		return errors.New("POD_ADDRESS is required with STANDBYS: a standby copies from the address the leader says (design B166)")
	}
	if c.standbys && len(c.origin.keys) == 0 {
		return errors.New("SEAL_KEYS is required with STANDBYS: the requests between replicas are signed under it (design B166)")
	}
	if c.standbys && c.execution.executionMode == executionServer {
		return errors.New("EXECUTION=server cannot be used with STANDBYS: its sandboxes are this host's (design B160)")
	}
	return nil
}

// validateSections checks the settings that come in groups, and those that only the leader puts to
// use: nothing may fail on a setting once the server has taken the leadership (B160).
func (c *configuration) validateSections() error {
	_, singleSignOnError := c.singleSignOn.options()
	return errors.Join(c.housekeeping.validate(), c.origin.validate(), c.validateLeaderAddress(), singleSignOnError,
		server.CheckTrustedOrigins(c.allowedOrigins), service.CheckBootstrapKey(c.bootstrapAdminKey))
}

// newEmitter writes the wide events as JSON lines, or for a terminal in development (LOG-013).
func newEmitter(development bool, output io.Writer) (wideevent.Emitter, error) {
	if development {
		return wideevent.NewDevEmitter(&wideevent.DevEmitterOptions{Writer: output})
	}
	return wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: server.NewRefusalLevels(output)}), nil
}

// openDatabase opens the pool of the leader's sessions (B81: named by installation and process,
// admitted only while the server leads), after the leader migrated and drained, and exports its
// gauges.
func openDatabase(ctx context.Context, values *configuration, metrics prometheus.Registerer, leader *leadership.Leader) (*pgxpool.Pool, error) {
	configuration, err := database.PoolConfig(values.databaseURL, int32(values.maximumConnections), leader) //nolint:gosec // G115: a pool size fits 32 bits
	if err != nil {
		return nil, err
	}
	leader.ConfigurePool(configuration)
	pool, err := database.Open(ctx, configuration)
	if err != nil {
		return nil, err
	}
	if err := database.RegisterPoolMetrics(metrics, server.Namespace, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// bootstrapAdmin stores the configured first admin key, a startup task with its own wide event
// (LOG-001); the key itself is never recorded (LOG-009).
func bootstrapAdmin(ctx context.Context, emitter wideevent.Emitter, keys *service.KeyService, key string) error {
	we := wideevent.Begin(emitter, "startup.bootstrap_admin")
	defer we.Emit()
	err := keys.EnsureBootstrapAdmin(wideevent.NewContext(ctx, we), key)
	if err != nil {
		we.Failure(err)
		return err
	}
	we.Success()
	return nil
}

// maintainFacts creates today's fact partitions and the days ahead before the first fact, a
// startup task with its own wide event (LOG-001). It never stops the start: another replica may
// hold the maintenance, the default partition takes the facts meanwhile, and the daily schedule
// runs it again.
func maintainFacts(ctx context.Context, emitter wideevent.Emitter, facts *service.FactService) {
	we := wideevent.Begin(emitter, "startup.facts_maintain")
	defer we.Emit()
	maintained, err := facts.Maintain(ctx)
	if err != nil {
		we.Failure(err)
		return
	}
	we.Bool("facts.maintained", maintained).Success()
}

// requestHousekeeping enqueues the pass after the start (B75), a startup task with its own wide
// event (LOG-001). The pass waits for the dispatcher's reconciliation and never holds up
// dispatching: it runs on the housekeeping worker.
func requestHousekeeping(ctx context.Context, emitter wideevent.Emitter, housekeeping *service.HousekeepingService) error {
	we := wideevent.Begin(emitter, "startup.housekeeping")
	defer we.Emit()
	job, err := housekeeping.RequestPass(wideevent.NewContext(ctx, we))
	if err != nil {
		we.Failure(err)
		return err
	}
	we.UUID("job.id", job).Success()
	return nil
}

// applicationOptions is what the application is built from.
type applicationOptions struct {
	Pool           *pgxpool.Pool
	Leader         *leadership.Leader
	Installation   uuid.UUID
	Health         *health.Health
	Emitter        wideevent.Emitter
	Metrics        *prometheus.Registry
	AllowedOrigins []string
	Version        string
	Execution      executionConfiguration
	// InsecureSessionCookie drops the Secure attribute of the browser's session cookie.
	InsecureSessionCookie bool
	// Prepared is what was built before the leadership.
	Prepared     *prepared
	Figures      figuresConfiguration
	Housekeeping housekeepingConfiguration
	// AgentGrace is B85's grace, which welcome tells the agents.
	AgentGrace time.Duration
	// Standbys says that other servers wait to take over (B85).
	Standbys bool
	// Publisher, when set, is told of every change of a project's repository and of the files
	// between agents (B166).
	Publisher copiesPublisher
	// CatchUpSources bring a project's objects from the other replicas to a new leader (B166).
	CatchUpSources []func(ctx context.Context, project uuid.UUID) error
	// LogSource, when set, asks the other replicas for a log's bytes (B163).
	LogSource service.LogSource
	// LogCopies, when set, has an agent told to forget a log only once a standby has it (B166).
	LogCopies service.LogCopies
	// Cut ends the jobs under way at a drain's cut; nil without standbys.
	Cut context.Context //nolint:containedctx // the process's one cut, a lifetime and no call's
	// AgentAbsence are the absent agents' series the standby registered; nil: the hub's own.
	AgentAbsence *service.AgentAbsence
	Origin       originConfiguration
}

// application is the wired service: what serve runs and the tests drive.
type application struct {
	pool         *pgxpool.Pool
	leader       *leadership.Leader
	registry     *livewire.Registry
	engine       *livewire.Engine
	worker       *jobs.Worker
	router       http.Handler
	emitter      wideevent.Emitter
	health       *health.Health
	metrics      *prometheus.Registry
	keys         *service.KeyService
	runs         *service.RunService
	dispatcher   *service.Dispatcher
	logStreams   *controller.LogController
	housekeeping *service.HousekeepingService
	figures      *service.FiguresService
	facts        *service.FactService
	origins      *service.OriginService
	trust        *service.TrustService
	agents       *service.AgentHub
	agentSockets *controller.AgentSocketController
	catchUp      *catchingUp // nil without standbys
	// nameLogs tells the standbys of the logs that ended, nil without standbys.
	nameLogs func(ctx context.Context) error
	// within is context.WithTimeout but in a test.
	within func(context.Context, time.Duration) (context.Context, context.CancelFunc)
}

// stores are livewire's Postgres adapters.
type stores struct {
	transactor  livewire.Transactor
	filters     *postgresadapter.FilterStore
	idempotency *postgresadapter.IdempotencyStore
	audit       *postgresadapter.AuditStore
	listener    *postgresadapter.Listener
	feed        livewire.ChangeFeed
}

// services are the business layer (ARC-001) and the repositories the execution's services add
// to it.
type services struct {
	projects            *service.ProjectService
	runs                *service.RunService
	keys                *service.KeyService
	units               *service.UnitPlanner // the planning of units runs
	unitViews           *service.RunUnitViewService
	unitRecords         *repository.RunUnitRepository
	runRecords          *repository.RunRepository
	projectRecords      *repository.ProjectRepository
	housekeepingRecords *repository.HousekeepingRepository
	facts               *service.FactService
	figures             *service.FiguresService
	insights            *service.InsightsService
	agents              *service.AgentHub
	agentRecords        *repository.AgentRepository
	keyRecords          *repository.KeyRepository
	runBlobs            *repository.RunBlobRepository
	// slots is the dispatcher's, which the figures read; newExecution sets it (dispatcherSlots).
	slots *dispatcherSlots
	// The origin mirror's: the project service resets the mirror and requests fetches through
	// them; origins is set once the origin service exists (originRequests).
	fetcher   *service.MirrorFetcher
	publisher *service.MirrorPublisher
	origins   *originRequests
	secrets   *service.OriginSecrets
	trust     *service.TrustService
}

// dispatcherSlots answers the dispatcher's slots to the figures: the figures are an observer of
// the dispatcher and read its slots, so main builds the figures first and hands them the
// dispatcher once it exists, before anything runs.
type dispatcherSlots struct {
	dispatcher *service.Dispatcher
}

func (d *dispatcherSlots) slots() (inUse, total int) {
	if d.dispatcher == nil {
		return 0, 0
	}
	return d.dispatcher.Slots()
}

// owesLog asks the dispatcher, made after the log service too, which logs are still owed.
func (d *dispatcherSlots) owesLog(run uuid.UUID) bool {
	return d.dispatcher != nil && d.dispatcher.OwesLog(run)
}

// settleSplit has the dispatcher look at an ended split run whose log has nothing yet.
func (d *dispatcherSlots) settleSplit(run uuid.UUID) {
	if d.dispatcher != nil {
		d.dispatcher.SettleSplit(run)
	}
}

// newApplication wires stores, repositories, services, the registry and the engine, the job
// worker and the router, in this order (LAY-002).
func newApplication(ctx context.Context, options *applicationOptions) (*application, error) {
	feedErrors, err := server.NewChangeFeedErrors(options.Emitter, options.Metrics)
	if err != nil {
		return nil, err
	}
	livewireStores, err := newStores(options.Pool, options.Leader, feedErrors)
	if err != nil {
		return nil, err
	}
	// A pass an admin requested acts as that admin, so its audit rows name them (JOB-011).
	jobStore, err := jobspostgres.New(&jobspostgres.Options{Pool: options.Pool, Propagators: []jobs.Propagator{jobsauth.Identity()}})
	if err != nil {
		return nil, err
	}
	reached := options.Prepared.clients
	if options.Publisher != nil {
		reached.remote.Publish(options.Publisher)
	}
	businessServices, err := newServices(ctx, options, livewireStores.audit, jobStore, reached.remote)
	if err != nil {
		return nil, err
	}
	identities, err := authentication.New(&authentication.Options{
		KeyService: businessServices.keys, Observer: authginadapter.Observe, InsecureCookie: options.InsecureSessionCookie,
		SingleSignOn: options.Prepared.singleSignOn,
	})
	if err != nil {
		return nil, err
	}
	agents, err := newAgents(options, businessServices, feedErrors) // before the dispatcher: EXECUTION=agent dispatches on the hub
	if err != nil {
		return nil, err
	}
	executing, err := newExecution(options, businessServices, reached, feedErrors, identities) // a revoked key or a signed-out session ends its log streams
	if err != nil {
		return nil, err
	}
	origins, webhooks, err := newOrigins(options, businessServices, reached, feedErrors, executing.dispatcher.Woken)
	if err != nil {
		return nil, err
	}
	engine, err := newEngine(options, livewireStores, identities, businessServices, executing.housekeeping)
	identities.AttachSockets(engine) // a revocation and a sign-out close their sockets at once
	if err != nil {
		return nil, err
	}
	worker, err := newWorker(options, livewireStores, jobStore, executing.housekeeping, businessServices.facts)
	if err != nil {
		return nil, err
	}
	router, err := server.NewRouter(&server.Options{
		Engine: engine, Public: publicRoutes(executing.git.Register, executing.objects.Register, executing.blobs.Register, webhooks.Register), Agents: agents.sockets.Register, Authenticated: executing.logs.Register, Authentication: identities, Emitter: options.Emitter, Metrics: options.Metrics,
		Health: options.Health, Version: options.Version, Available: options.Leader.Available, Fence: options.Leader.FenceContext,
		UI: options.Prepared.ui, TrustedOrigins: options.AllowedOrigins,
	})
	if err != nil {
		return nil, err
	}
	return &application{
		pool: options.Pool, leader: options.Leader,
		registry: engine.Registry(), engine: engine, worker: worker, router: router, emitter: options.Emitter, health: options.Health,
		metrics: options.Metrics, keys: businessServices.keys, runs: businessServices.runs, dispatcher: executing.dispatcher, logStreams: executing.logs,
		figures: businessServices.figures, facts: businessServices.facts,
		housekeeping: executing.housekeeping, origins: origins, trust: businessServices.trust, agents: businessServices.agents, agentSockets: agents.sockets, catchUp: executing.catchUp,
	}, nil
}

// publicRoutes mounts the routes outside the API key's middleware, each authenticated its own way.
func publicRoutes(register ...func(router gin.IRouter)) func(router gin.IRouter) {
	return func(router gin.IRouter) {
		for _, mount := range register {
			mount(router)
		}
	}
}

func newStores(pool *pgxpool.Pool, leader *leadership.Leader, feedErrors func(err error)) (*stores, error) {
	var created stores
	var failures [6]error
	var transactor *postgresadapter.Transactor
	transactor, failures[0] = postgresadapter.NewTransactor(&postgresadapter.TransactorOptions{Pool: pool})
	created.transactor = database.NewTransactor(transactor) // commits on database.CommitContext (B81)
	created.filters, failures[1] = postgresadapter.NewFilterStore(&postgresadapter.FilterStoreOptions{Pool: pool})
	created.idempotency, failures[2] = postgresadapter.NewIdempotencyStore(&postgresadapter.IdempotencyStoreOptions{Pool: pool})
	created.audit, failures[3] = postgresadapter.NewAuditStore(&postgresadapter.AuditStoreOptions{Pool: pool})
	created.listener, failures[4] = postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		// the change feed's dedicated connection, configured like the pool's (design B1: LISTEN/NOTIFY)
		Connect: leader.Listener(pool),
		OnError: feedErrors, // LOG-002: a retried connection or a dropped notification is recorded and counted
	})
	created.feed = leader.Feed(created.listener) // listens while the server leads (B81)
	return &created, errors.Join(failures[:]...)
}

// newServices builds the business services, on the clients built before them (LAY-002): the run
// service pins commits and counts trees in remote (B75, B92), the mirror publishes into it (B111).
func newServices(ctx context.Context, options *applicationOptions, auditor repository.Auditor, jobStore *jobspostgres.Store, remote *git.Repositories) (*services, error) {
	pool := options.Pool
	keyRepository, keyFailure := repository.NewKeyRepository(&repository.KeyRepositoryOptions{Pool: pool, Auditor: auditor})
	projectRepository, projectFailure := repository.NewProjectRepository(&repository.ProjectRepositoryOptions{Pool: pool, Auditor: auditor})
	runRepository, runFailure := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: pool, Auditor: auditor})
	housekeepingRepository, housekeepingFailure := repository.NewHousekeepingRepository(&repository.HousekeepingRepositoryOptions{Pool: pool, Auditor: auditor, JobStore: jobStore})
	factRepository, factFailure := repository.NewFactRepository(&repository.FactRepositoryOptions{Pool: pool})
	agentRepository, agentFailure := repository.NewAgentRepository(&repository.AgentRepositoryOptions{Pool: pool, Auditor: auditor})
	rollupRepository, rollupFailure := repository.NewRollupRepository(&repository.RollupRepositoryOptions{Pool: pool})
	runBlobRepository, runBlobFailure := repository.NewRunBlobRepository(&repository.RunBlobRepositoryOptions{Pool: pool, Auditor: auditor})
	if err := errors.Join(keyFailure, projectFailure, runFailure, housekeepingFailure, factFailure, agentFailure, rollupFailure, runBlobFailure); err != nil {
		return nil, err
	}
	created := services{
		secrets:    options.Prepared.secrets,
		runRecords: runRepository, projectRecords: projectRepository, housekeepingRecords: housekeepingRepository, agentRecords: agentRepository,
		keyRecords: keyRepository, runBlobs: runBlobRepository, slots: &dispatcherSlots{}, origins: &originRequests{},
	}
	// The projects' admission boundaries (B114), one set for the publisher, the change of an origin
	// and the trust index.
	locks := service.NewProjectLocks()
	var err error
	if created.trust, err = service.NewTrustService(&service.TrustServiceOptions{
		Locks: locks, Walker: remote, Projects: projectRepository, Leadership: options.Leader, Emitter: options.Emitter,
		AwaitFetch: options.Standbys, MaximumPerBranch: options.Origin.trustPerBranch, MaximumPerProject: options.Origin.trustPerProject,
		Registerer: options.Metrics, Namespace: server.Namespace,
	}); err != nil {
		return nil, err
	}
	if created.fetcher, created.publisher, err = newMirror(&options.Origin, mirrorParts{
		remote: remote, projects: projectRepository, consolidations: housekeepingRepository, locks: locks, trust: created.trust,
	}); err != nil {
		return nil, err
	}
	if err := requireSealKeys(ctx, created.secrets, projectRepository, options.Emitter); err != nil {
		return nil, err
	}
	var failures [6]error
	created.keys, failures[0] = service.NewKeyService(&service.KeyServiceOptions{KeyRepository: keyRepository})
	created.projects, failures[1] = service.NewProjectService(&service.ProjectServiceOptions{
		ProjectRepository: projectRepository, Mirror: created.publisher, Locks: locks, Leadership: options.Leader, Fetches: created.origins,
		Secrets: created.secrets, Trust: created.trust,
	})
	if err := created.addUnits(pool, runRepository, remote); err != nil {
		return nil, err
	}
	created.runs, failures[2] = service.NewRunService(&service.RunServiceOptions{
		Units: created.units, RunRepository: runRepository, Pins: remote, Trees: remote,
		TreeBounds: options.Execution.treeBounds(), ServerVersion: options.Version, ServerExecutes: options.Execution.executionMode == executionServer,
	})
	created.facts, failures[3] = service.NewFactService(&service.FactServiceOptions{
		FactRepository: factRepository, Emitter: options.Emitter, RetentionDays: options.Figures.factRetentionDays,
		RollupRepository: rollupRepository, TimeZone: options.Figures.timeZone, Registerer: options.Metrics, Namespace: server.Namespace,
	})
	created.figures, failures[4] = service.NewFiguresService(&service.FiguresServiceOptions{
		RunRepository: runRepository, Slots: created.slots.slots, TimeZone: options.Figures.timeZone, Emitter: options.Emitter,
	})
	created.insights, failures[5] = service.NewInsightsService(&service.InsightsServiceOptions{
		RollupRepository: rollupRepository, TimeZone: options.Figures.timeZone,
	})
	return &created, errors.Join(failures[:]...)
}

// newEngine builds the registry with its Observer and StartUnit (Prometheus and wide events)
// and the engine on livewire's Postgres stores.
func newEngine(
	options *applicationOptions, livewireStores *stores, identities *authentication.Authentication, businessServices *services, housekeeping *service.HousekeepingService,
) (*livewire.Engine, error) {
	metrics, err := prometheusadapter.New(&prometheusadapter.Options{Registerer: options.Metrics, Namespace: server.Namespace})
	if err != nil {
		return nil, err
	}
	registry, err := controller.NewRegistry(&controller.RegistryOptions{
		ProjectService: businessServices.projects, RunService: businessServices.runs, KeyService: businessServices.keys, HousekeepingService: housekeeping,
		FiguresService: businessServices.figures, InsightsService: businessServices.insights, AgentHub: businessServices.agents,
		RunUnitViewService: businessServices.unitViews,
		Observer:           server.NewObserver(metrics, identities.KeyRevoked), StartUnit: server.NewUnitStarter(options.Emitter, options.Leader.FenceContext),
		CommitWaits: businessServices.origins,
	})
	if err != nil {
		return nil, err
	}
	return livewire.NewEngine(&livewire.EngineOptions{
		// The record's changes, while the server leads (B81), the figures' own (B43), so a live read
		// of the figures re-runs after the figures applied a change, and those of the agents' room.
		Registry: registry, ChangeFeed: businessServices.figures.Feed(businessServices.agents.Feed(livewireStores.feed)), IdentitySource: identities, Transactor: livewireStores.transactor,
		// Saves of filters commit on database.CommitContext (B81); the job controller's sweeps
		// take the store itself.
		FilterStore: database.NewFilterStore(livewireStores.filters), IdempotencyStore: livewireStores.idempotency, AuditStore: livewireStores.audit,
		AllowedOrigins: options.AllowedOrigins, SameHostOnly: len(options.AllowedOrigins) == 0,
	})
}

// newWorker builds the job worker of the maintenance schedules and the housekeeping passes, with
// one wide event per attempt and the queue metrics (JOB-010).
func newWorker(
	options *applicationOptions, livewireStores *stores, jobStore *jobspostgres.Store, housekeeping *service.HousekeepingService, facts *service.FactService,
) (*jobs.Worker, error) {
	wideEvents, err := wideeventadapter.NewMiddleware(&wideeventadapter.Options{Emitter: options.Emitter})
	if err != nil {
		return nil, err
	}
	queues := []string{controller.QueueMaintenance, model.QueueHousekeeping}
	jobMetrics, err := jobsprometheus.New(&jobsprometheus.Options{Registerer: options.Metrics, Namespace: server.Namespace, DepthSource: jobStore, Queues: queues})
	if err != nil {
		return nil, err
	}
	worker, err := jobs.NewWorker(&jobs.WorkerOptions{
		Store:        jobStore,
		DrainTimeout: workerDrain(options.Standbys),
		Queues: map[string]jobs.QueueOptions{
			controller.QueueMaintenance: {Concurrency: maintenanceWorker, PollInterval: maintenancePoll},
			// one pass at a time per process (B75)
			model.QueueHousekeeping: {Concurrency: 1, PollInterval: maintenancePoll},
		},
		Middleware:  jobMiddleware(options.Cut, fenced(options.Leader), wideEvents),
		Observer:    jobMetrics,
		Propagators: []jobs.Propagator{jobsauth.Identity()},
		Schedules:   controller.Schedules(&controller.ScheduleOptions{HousekeepingAt: options.Housekeeping.next(), FactsAt: options.Housekeeping.next(), KeepsPushes: options.Standbys}),
	})
	if err != nil {
		return nil, err
	}
	jobController, err := controller.NewJobController(&controller.JobControllerOptions{
		FilterStore: livewireStores.filters, IdempotencyStore: livewireStores.idempotency, AuditStore: livewireStores.audit, HousekeepingService: housekeeping,
		FactService: facts,
	})
	if err != nil {
		return nil, err
	}
	return worker, jobController.Register(worker)
}

// fenced is the job worker's middleware that bounds a job's database work by the leadership
// (B81): a pause ends it, as it ends the worker's run (WhileLeading), whose draining jobs would
// otherwise go on writing.
func fenced(leader *leadership.Leader) jobs.Middleware {
	return func(next jobs.Handler) jobs.Handler {
		return func(ctx context.Context, claim *jobs.Claim) error {
			ctx, release := leader.FenceContext(ctx)
			defer release()
			return next(ctx, claim)
		}
	}
}

// recordUnready records a failed readiness check on a wide event of its own, never blocking.
func recordUnready(emitter wideevent.Emitter) func(name string, err error) {
	return func(name string, err error) {
		we := wideevent.Begin(emitter, "health.check")
		we.String("health.check", name)
		if errors.Is(err, errStandby) {
			we.Bool("health.standby", true) // normal while another server leads
		}
		we.Failure(err)
		we.Emit()
	}
}

// serve serves the front at once and leads the installation beside it, then runs the engine, the
// job worker, the dispatcher and the leadership until ctx ends or the leadership does (fail-stop,
// B81), then drains (LAY-003): the API within shutdownLimit, readiness delay included, the worker
// within its DrainTimeout, side by side, so both fit a 30 s termination grace period; the engine
// stops once the API drained. The router serves, and readiness may pass, only once the start's
// reconciliation completed (B66); the leader's lock is released last.
func serve(ctx context.Context, front *front, values *configuration, listening listeners) error {
	group, groupContext := errgroup.WithContext(ctx)
	apiListener, accepted := dismissable(listening.api, values.standbys)
	front.accepted = accepted
	// The engine outlives SIGTERM: live subscribers keep getting the changes that requests commit
	// during the readiness delay and the drain; it stops after the API drained (LAY-003).
	engineContext, stopEngine := context.WithCancel(context.WithoutCancel(groupContext))
	defer stopEngine()
	writers := front.writersContext(groupContext, engineContext, accepted)
	front.listenForReplicas(groupContext, group, listening.replicas) // before lead reads its address
	group.Go(recovering(func() error {
		defer stopEngine()
		if err := listen(groupContext, front.api, apiListener); err != nil {
			return err
		}
		if values.standbys {
			front.drainForStandby(context.WithoutCancel(groupContext), accepted, front, front.handOver)
			return nil
		}
		api := drainer{health: front, readinessDelay: values.readinessDelay(), budget: shutdownLimit - values.readinessDelay(), wait: wait}
		return api.drain(context.WithoutCancel(groupContext), front.api, front)
	}))
	group.Go(recovering(func() error { return serveMetrics(groupContext, front.metrics, listening.metrics, values.standbys) }))
	group.Go(recovering(func() error {
		application, err := lead(groupContext, front, values)
		if err != nil || application == nil {
			return err
		}
		group.Go(recovering(func() error { return application.engine.Run(engineContext) }))
		group.Go(recovering(func() error { return application.dispatcher.Run(writers) }))
		group.Go(recovering(func() error { return application.agents.Run(writers) }))
		// The figures read and the facts write only while the server leads (B81); a resume runs
		// them again, and the feed's resynchronisation brings them up to date.
		group.Go(recovering(func() error { return application.leader.WhileLeading(groupContext, application.figures.Run) }))
		group.Go(recovering(func() error { return application.leader.WhileLeading(groupContext, application.facts.Run) }))
		// The origins' fetches run while the server leads; each leading period fetches every
		// mirrored project again (B112 (5)).
		group.Go(recovering(func() error { return application.origins.Run(groupContext) }))
		// The trust index is built at each leading period's start and kept by the fetches (B114).
		group.Go(recovering(func() error { return application.trust.Run(groupContext) }))
		if catching := application.catchUp; catching != nil {
			group.Go(recovering(func() error {
				return application.leader.WhileLeading(groupContext, catching.lead(groupContext, front.emitter))
			}))
		}
		if application.nameLogs != nil {
			group.Go(recovering(func() error { return application.leader.WhileLeading(groupContext, application.nameLogs) }))
		}
		group.Go(recovering(func() error {
			// The startup's writes come first, so the worker's first poll finds the pass they
			// requested (B75), instead of the next one a minute later.
			if err := front.publish(groupContext, application, values.bootstrapAdminKey); err != nil {
				return err
			}
			front.announce(groupContext, group, application.leader) // the router is there to answer
			return front.work(groupContext, application)
		}))
		// Only a paused leader with standbys dismisses its agents, and then lets go of every
		// other connection too (B162).
		if accepted != nil {
			application.agents.OnDismissal(accepted.take)
		}
		return application.leader.Run(writers, application.leadershipHooks())
	}))
	err := group.Wait()
	if values.standbys {
		_ = front.api.Close()           // it answered 503 until now; the lock goes next
		_ = front.replicaServer.Close() // behind the handover, which needed it
	}
	// Every writer drained: only now the pool closes and the leader's lock goes (LAY-003, B81).
	front.close()
	front.ended()
	return err
}

// writersContext is what the server's writing work and its requests run under: they end with the
// server's stop, ctx; with standbys only at the drain's cut, once no answer can still pass for a
// whole one (B160), which is the engine's end. It wires the servers to that cut.
func (f *front) writersContext(ctx, engine context.Context, accepted *acceptedConnections) context.Context {
	if !f.standbys {
		return ctx
	}
	f.cut = engine
	f.api.ConnState = accepted.observe
	f.api.BaseContext = func(net.Listener) context.Context { return engine }
	f.replicaServer.BaseContext = f.api.BaseContext
	return engine
}

// listenForReplicas serves the replicas' port, where listener is not nil, in group. The server
// goes on behind ctx's end, through the drain and the handover: serve closes it behind them.
func (f *front) listenForReplicas(ctx context.Context, group *errgroup.Group, listener net.Listener) {
	if listener == nil {
		return
	}
	f.replicasBound = listener.Addr()
	group.Go(recovering(func() error { return listen(ctx, f.replicaServer, listener) }))
}

// serveMetrics serves the metrics until ctx ends and then stops their server. Nobody waits for a
// scrape, so with standbys it is closed at once: an idle connection would hold the lock to the
// forced end (B160).
func serveMetrics(ctx context.Context, server *http.Server, listener net.Listener, standbys bool) error {
	if err := listen(ctx, server, listener); err != nil {
		return err
	}
	if standbys {
		return server.Close()
	}
	metrics := drainer{budget: shutdownLimit, wait: wait}
	return metrics.drain(context.WithoutCancel(ctx), server, nil)
}

// httpServer is what drain stops: an *http.Server.
type httpServer interface {
	Shutdown(ctx context.Context) error
	Close() error
}

// socketCloser is what drain ends the sockets with: the engine.
type socketCloser interface {
	Close(ctx context.Context) error
}

// socketClosers close the sockets of the livewire engine and of the log streams together.
type socketClosers []socketCloser

// Close closes each within ctx and answers their failures.
func (c socketClosers) Close(ctx context.Context) error {
	var failures []error
	for _, closer := range c {
		failures = append(failures, closer.Close(ctx))
	}
	return errors.Join(failures...)
}

// atOnce are socketClosers closed all at once, as a drain to a standby closes them: it has no
// time for one to wait for another's clients.
type atOnce socketClosers

// Close closes each within ctx and answers their failures.
func (c atOnce) Close(ctx context.Context) error {
	failures := make([]error, len(c))
	var closing sync.WaitGroup
	for index, closer := range c {
		closing.Go(func() { failures[index] = recovering(func() error { return closer.Close(ctx) })() })
	}
	closing.Wait()
	return errors.Join(failures...)
}

// drainer stops serving in order (LAY-003).
type drainer struct {
	health         interface{ SetDraining() }                     // the readiness it withdraws; nil for none
	readinessDelay time.Duration                                  // how long the load balancer gets to notice
	budget         time.Duration                                  // the drain's one budget
	wait           func(ctx context.Context, delay time.Duration) // waits for delay or ctx
}

// wait waits for delay unless ctx ends first; a deadline, not a poll (design B1).
func wait(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// drain withdraws readiness and waits the readiness delay; then, within one budget, the server
// stops accepting and waits for its requests, closes the connections still open when the budget
// is spent, and the sockets end with 1001. A nil sockets skips its step.
func (d drainer) drain(ctx context.Context, server httpServer, sockets socketCloser) error {
	if d.health != nil {
		d.health.SetDraining()
		d.wait(ctx, d.readinessDelay)
	}
	bounded, cancel := context.WithTimeout(ctx, d.budget)
	defer cancel()
	err := server.Shutdown(bounded)
	if err != nil {
		err = errors.Join(err, server.Close())
	}
	if sockets != nil {
		err = errors.Join(err, sockets.Close(bounded))
	}
	return err
}

// newServer bounds what one client can hold (LAY-006); the socket is hijacked and keeps no
// deadline of the server's.
func newServer(address string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr: address, Handler: handler, MaxHeaderBytes: 64 << 10,
		ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 120 * time.Second,
	}
}

// listeners are the server's open ports; replicas is nil without standbys.
type listeners struct{ api, metrics, replicas net.Listener }

// bind opens the listeners of the API, the metrics and, unless replicaServer is nil, the replicas
// before anything serves, and records the addresses they got on a wide event of its own (LOG-001):
// an address with port 0 gets a free port, which the end-to-end suite reads from this event instead
// of polling for the server.
func bind(ctx context.Context, emitter wideevent.Emitter, apiServer, metricsServer, replicaServer *http.Server) (listeners, error) {
	we := wideevent.Begin(emitter, "startup.listen")
	defer we.Emit()
	var configuration net.ListenConfig
	var opened []net.Listener
	open := func(server *http.Server, field string) (net.Listener, error) {
		listener, err := configuration.Listen(ctx, "tcp", server.Addr)
		if err != nil {
			err = fmt.Errorf("listen on %s: %w", server.Addr, err)
			we.Failure(err)
			for _, earlier := range opened {
				err = errors.Join(err, earlier.Close())
			}
			return nil, err
		}
		opened = append(opened, listener)
		we.String(field, listener.Addr().String())
		return listener, nil
	}
	var listening listeners
	var err error
	if listening.api, err = open(apiServer, "listen.api"); err != nil {
		return listeners{}, err
	}
	if listening.metrics, err = open(metricsServer, "listen.metrics"); err != nil {
		return listeners{}, err
	}
	if replicaServer != nil {
		if listening.replicas, err = open(replicaServer, "listen.replicas"); err != nil {
			return listeners{}, err
		}
	}
	we.Success()
	return listening, nil
}

// listen serves on listener until ctx ends, or answers why the server failed.
func listen(ctx context.Context, server *http.Server, listener net.Listener) error {
	failed := make(chan error, 1)
	go func() { failed <- recovering(func() error { return server.Serve(listener) })() }()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
		return nil
	}
}

// recovering turns a panic in work into an error for its errgroup (CON-001).
func recovering(work func() error) func() error {
	return func() (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				err = fmt.Errorf("panic: %v\n%s", recovered, debug.Stack())
			}
		}()
		return work()
	}
}

// plannedLayouts is how many trees' layouts the planner of units runs keeps.
const plannedLayouts = 16

// addUnits adds the services of units runs: their planning (B120), which reads a run's tree from
// remote, and the reads of their units, both on one repository of the units.
func (s *services) addUnits(pool *pgxpool.Pool, runs *repository.RunRepository, remote *git.Repositories) error {
	stored, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: pool})
	if err != nil {
		return err
	}
	s.unitRecords = stored
	if s.units, err = service.NewUnitPlanner(&service.UnitPlannerOptions{
		RunRepository: runs, RunUnitRepository: stored, Trees: remote.Tree, Layouts: units.NewLayouts(plannedLayouts),
	}); err != nil {
		return err
	}
	s.unitViews, err = service.NewRunUnitViewService(&service.RunUnitViewServiceOptions{RunRepository: runs, RunUnitRepository: stored})
	return err
}
