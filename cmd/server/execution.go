package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire/postgresadapter"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/client/docker"
	"github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/datadir"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/process"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

const (
	mebibyte = 1 << 20
	// gitProgram is found on PATH: the server's image carries git (docker/server.Dockerfile).
	gitProgram = "git"
)

// validate refuses values the execution cannot work with, at startup (CFG-003).
func (c executionConfiguration) validate() error {
	if c.executionMode != executionServer && c.executionMode != executionAgent {
		return fmt.Errorf("EXECUTION must be %s or %s", executionServer, executionAgent)
	}
	if !filepath.IsAbs(c.dataDirectory) || c.dockerProgram == "" {
		return errors.New("DATA_DIRECTORY must be an absolute path and DOCKER_BINARY not empty")
	}
	if c.runsAtOnce < 1 || c.sandboxCPUs < 1 || c.sandboxMemoryMebibytes < 1 || c.sandboxProcesses < 1 || c.packMaximumMebibytes < 1 || c.workspaceMaximumMebibytes < 1 || c.workspaceMaximumFiles < 1 || c.waitingDeadlineSeconds < 1 {
		return errors.New("RUNS_AT_ONCE, SANDBOX_CPUS, SANDBOX_MEMORY_MEBIBYTES, SANDBOX_PROCESSES, PACK_MAXIMUM_MEBIBYTES, WORKSPACE_MAXIMUM_MEBIBYTES, WORKSPACE_MAXIMUM_FILES and WAITING_DEADLINE_SECONDS must be at least 1")
	}
	if c.blobDiskFloorGibibytes < 0 {
		return errors.New("BLOB_DISK_FLOOR_GIBIBYTES must be at least 0")
	}
	if c.blobsMaximumGibibytes < 0 || int64(c.blobsMaximumGibibytes) > math.MaxInt64>>30 {
		return fmt.Errorf("BLOBS_MAXIMUM_GIBIBYTES must be 0 to %d", int64(math.MaxInt64>>30))
	}
	if err := model.CheckSandboxTmpfs(int64(c.sandboxTmpfsMebibytes)*mebibyte, int64(c.sandboxMemoryMebibytes)*mebibyte); err != nil {
		return fmt.Errorf("SANDBOX_TMPFS_MEBIBYTES is %d, SANDBOX_MEMORY_MEBIBYTES %d: %w", c.sandboxTmpfsMebibytes, c.sandboxMemoryMebibytes, err)
	}
	if c.answerMaximumAgeHours < 1 || c.answerMaximumAgeHours > maximumAnswerAgeHours {
		return fmt.Errorf("ANSWER_MAXIMUM_AGE_HOURS must be 1 to %d", maximumAnswerAgeHours)
	}
	return nil
}

// treeBounds are B71's bounds of a workspace, which the run service applies at intake (B92).
func (c executionConfiguration) treeBounds() model.TreeBounds {
	return model.TreeBounds{MaximumFiles: int64(c.workspaceMaximumFiles), MaximumBytes: int64(c.workspaceMaximumMebibytes) * mebibyte}
}

// maximumAnswerAgeHours bounds ANSWER_MAXIMUM_AGE_HOURS: a year.
const maximumAnswerAgeHours = 24 * 366

// newClients builds the git repositories, with their hook directory written and every stale
// ref lock removed (B75) and their holds measured, the container
// runtime's client and the run logs.
func newClients(values executionConfiguration, installation uuid.UUID, metrics prometheus.Registerer, emitter wideevent.Emitter, keepPacks bool) (*clients, error) {
	created := clients{installation: installation}
	holds, err := git.NewHoldMetrics(metrics, server.Namespace)
	if err != nil {
		return nil, err
	}
	executable, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("the server's own binary, for limit-exec: %w", err)
	}
	created.remote, err = git.New(&git.Options{
		Runner: process.Exec{}, Program: gitProgram, DataDirectory: values.dataDirectory, MaximumPackBytes: int64(values.packMaximumMebibytes) * mebibyte,
		HoldMetrics: holds, LimitExecutable: executable, KeepPacks: keepPacks,
	})
	if err != nil {
		return nil, err
	}
	if err := created.remote.Prepare(); err != nil {
		return nil, err
	}
	// Nothing admits a push or a fetch yet. A git that outlived the
	// previous server still holds its repository's refs lock, which is then skipped; every other
	// ref lock is stale.
	if err := service.RemoveStaleRefLocks(context.Background(), created.remote, emitter); err != nil {
		return nil, err
	}
	if values.executionMode == executionServer { // with the agents the server has no container runtime (B80, W8g)
		socket, err := engineSocket(values)
		if err != nil {
			return nil, err
		}
		created.sandboxes, err = docker.New(&docker.Options{
			Runner: process.Exec{}, Program: values.dockerProgram, Socket: socket, Instance: installation.String(), CPUs: values.sandboxCPUs,
			MemoryBytes: int64(values.sandboxMemoryMebibytes) * mebibyte, Processes: values.sandboxProcesses,
			TmpfsBytes: int64(values.sandboxTmpfsMebibytes) * mebibyte,
		})
		if err != nil {
			return nil, err
		}
	}
	created.room = service.NewRoomLedger(values.dataDirectory)
	created.logs, err = runlog.New(&runlog.Options{DataDirectory: values.dataDirectory})
	return &created, err
}

// engineSocket is the one engine of DOCKER_ENGINE_API, resolved at the start (docker.EngineSocket)
// and pinned for the Engine API and every command line alike (B74). Only Docker's command line is
// pinned by DOCKER_HOST: another (Podman follows its own connections) refuses the start. Empty
// without DOCKER_ENGINE_API: the command line only.
func engineSocket(values executionConfiguration) (string, error) {
	if !values.dockerEngineAPI {
		return "", nil
	}
	if filepath.Base(values.dockerProgram) != "docker" {
		return "", fmt.Errorf("DOCKER_ENGINE_API: %w: DOCKER_BINARY %s is not Docker's command line", docker.ErrEngineUnreachable, values.dockerProgram)
	}
	socket, err := docker.EngineSocket(os.Environ())
	if err != nil {
		return "", fmt.Errorf("DOCKER_ENGINE_API: %w", err)
	}
	return socket, nil
}

// engineReadTimeout bounds the start's one read of the engine's version.
const engineReadTimeout = 10 * time.Second

// reportExecution says at the start which EXECUTION the server runs and whether the default chose
// it: since W8g the default is the agents, so a host that left EXECUTION unset switched with its
// upgrade (docs/deployment.md, "Switching to agents"): such a start is degraded, so it stands out.
// Its gauge, builder_execution, lets the alerts tell a server with agents from one without
// (deploy/prometheus: no agent connected).
func reportExecution(emitter wideevent.Emitter, registerer prometheus.Registerer, values executionConfiguration) error {
	we := wideevent.Begin(emitter, "startup.execution")
	we.String("execution.mode", values.executionMode).Bool("execution.defaulted", values.executionDefaulted)
	if values.executionDefaulted {
		we.Bool("degraded", true)
	}
	we.Success()
	we.Emit()
	return server.RegisterExecution(registerer, values.executionMode)
}

// reportEngine says once, at the start, whether the runtime's engine reports every kill for
// memory (B63, docker.MinimumReliableEngine): in a wide event, degraded when it does not, and in
// the gauge builder_runtime_memory_kills_reported. Readiness does not fail for it: an older engine
// still runs every run, and may report a kill for memory as red with exit 137. An engine the server
// cannot read at all fails the start (W8g): a host that runs M1's executor without
// compose.server-execution.yaml has no socket, and would error every run.
func reportEngine(sandboxes *docker.Sandboxes, emitter wideevent.Emitter, registerer prometheus.Registerer) error {
	ctx, cancel := context.WithTimeout(context.Background(), engineReadTimeout)
	defer cancel()
	version, err := sandboxes.EngineVersion(ctx)
	reported := err == nil && docker.ReportsEveryMemoryKill(version)
	we := wideevent.Begin(emitter, "startup.runtime")
	we.String("engine.version", version).String("engine.minimum_reliable", docker.MinimumReliableEngine).Bool("engine.reports_every_memory_kill", reported)
	if err != nil {
		we.Failure(err)
		we.Emit()
		return fmt.Errorf("EXECUTION=server: the container runtime cannot be reached (a compose host adds compose.server-execution.yaml, "+
			"docs/deployment.md, \"Changes an upgrade needs\"): %w", err)
	}
	if !reported {
		we.Bool("degraded", true)
	}
	we.Success()
	we.Emit()
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: server.Namespace, Subsystem: "runtime", Name: "memory_kills_reported",
		Help: "1 when the container runtime's engine is one that reports every kill for memory (B63), 0 when it may report one as red with exit 137.",
	})
	if reported {
		gauge.Set(1)
	}
	if err := registerer.Register(gauge); err != nil {
		return fmt.Errorf("register the runtime's gauge: %w", err)
	}
	return nil
}

// reportMirror checks once, at the start, whether the server's git can mirror an origin (B111)
// and says so in a wide event, degraded when it cannot. Readiness does not fail for it: a server
// that cannot mirror still serves every pushed run; it mirrors nothing and gives no trust.
func reportMirror(remote *git.Repositories, emitter wideevent.Emitter) error {
	ctx, cancel := context.WithTimeout(context.Background(), engineReadTimeout)
	defer cancel()
	err := remote.CheckMirrorPrerequisite(ctx)
	we := wideevent.Begin(emitter, "startup.mirror")
	we.Bool("mirror.available", err == nil)
	if err != nil {
		we.Err("mirror.error", err).Bool("degraded", true)
	}
	we.Success()
	we.Emit()
	return err
}

// installationFile holds the installation's id in the data directory.
const installationFile = "installation-id"

// installationOf names this installation among the runtime's users (docker.InstanceLabel) and in
// the database (B81: the leadership row, every session's application_name): a UUID kept in the
// data directory, published once (datadir.ID). An empty or broken id file is replaced with a new
// id and a loud event. The caller holds the data directory's lock (lockDataDirectory).
func installationOf(dataDirectory string, emitter wideevent.Emitter) (uuid.UUID, error) {
	return keepInstallation(dataDirectory, uuid.New(), emitter)
}

// keepInstallation answers the id the data directory holds, publishing id when it holds none.
func keepInstallation(dataDirectory string, id uuid.UUID, emitter wideevent.Emitter) (uuid.UUID, error) {
	return datadir.Keep(dataDirectory, installationFile, id, func(path string) {
		we := wideevent.Begin(emitter, "startup.installation")
		we.String("installation.file", path).Bool("degraded", true).Failure(errors.New("the installation id file holds no id; a new one replaces it"))
		we.Emit()
	})
}

// lockFile is the data directory's lock, held by the one server that uses it.
const lockFile = "lock"

// lockDataDirectory takes the data directory's lock (datadir.Lock): two servers on one directory
// would remove each other's sandboxes and write the same repositories (B81 (1)). A second server
// waits for the lock, a standby, and says so on a wide event of its own, emitted before the wait.
func lockDataDirectory(ctx context.Context, dataDirectory string, emitter wideevent.Emitter) (*datadir.Held, error) {
	return datadir.Lock(ctx, dataDirectory, lockFile, func(path string) {
		we := wideevent.Begin(emitter, "startup.data_lock")
		we.String("data_lock.file", path).String("data_lock.state", "another builder server uses the data directory; waiting for it to end").Success()
		we.Emit()
	})
}

// clients are what the execution reaches outside the process: git, the container runtime (M1's
// executor only, EXECUTION=server) and the files of the run logs.
type clients struct {
	installation uuid.UUID
	remote       *git.Repositories
	sandboxes    *docker.Sandboxes // nil with the agents
	logs         *runlog.Logs
	// mirror is nil when the server's git can mirror an origin, model.ErrMirrorUnavailable with
	// the reason otherwise (B111).
	mirror error
	// room is the data volume's one ledger: the collection's windows and, from W5b, the origin's
	// fetches reserve in it (B112, B117).
	room *service.RoomLedger
}

// serverSandboxes are M1's executor's sandboxes as the services take them: none (a nil interface,
// never a nil pointer in one) with the agents.
func (c *clients) serverSandboxes() service.Sandboxes {
	if c.sandboxes == nil {
		return nil
	}
	return c.sandboxes
}

// images reads the image digests of B74's lookup, from the server's runtime: none with the agents,
// whose reports name them (B83, B91).
func (c *clients) images() service.Images {
	if c.sandboxes == nil {
		return nil
	}
	return c.sandboxes
}

// sandboxPolicy is the sandbox's part of the execution policy (B74): M1's create arguments, none
// with the agents, whose limits come with their hello (B130).
func (c *clients) sandboxPolicy() []string {
	if c.sandboxes == nil {
		return nil
	}
	return c.sandboxes.Policy()
}

// execution is the git remote, the executor, the log stream and housekeeping, wired.
type execution struct {
	git          *controller.GitController
	objects      *controller.AgentObjectsController
	blobs        *controller.AgentBlobsController
	logs         *controller.LogController
	dispatcher   *service.Dispatcher
	housekeeping *service.HousekeepingService
	catchUp      *catchingUp // nil without standbys
}

// The executions of EXECUTION (B80): M1's executor in the server's process until W8g, or the
// agents.
const (
	executionServer = "server"
	executionAgent  = "agent"
)

// dispatching are the services the dispatcher dispatches through.
type dispatching struct {
	mender     *service.LogMender
	intake     *service.IntakeService
	executions *service.ExecutionService
	answers    *service.AnswerService
	reached    *clients
	catchUp    *catchingUp // nil without standbys
}

// newDispatcher wires the dispatcher on a LISTEN connection of its own (livewire's engine owns
// the other, design B1; its failures are recorded and counted with the engine's, LOG-002) and the
// Agents of EXECUTION.
func newDispatcher(options *applicationOptions, businessServices *services, with *dispatching, feedErrors func(err error)) (*service.Dispatcher, error) {
	feed, err := postgresadapter.NewListener(&postgresadapter.ListenerOptions{
		Connect: func(ctx context.Context) (*pgx.Conn, error) {
			return pgx.ConnectConfig(ctx, options.Pool.Config().ConnConfig.Copy())
		},
		OnError: feedErrors,
	})
	if err != nil {
		return nil, err
	}
	onAgents, err := agentsOf(options, businessServices, with)
	if err != nil {
		return nil, err
	}
	if dispatch, ok := onAgents.(*service.AgentDispatch); ok && with.catchUp != nil {
		with.catchUp.dispatch = dispatch
	}
	unitLogs, err := unitLogsOf(options, businessServices, with)
	if err != nil {
		return nil, err
	}
	if with.catchUp != nil {
		with.catchUp.removeOwnLogs = func(ctx context.Context) error {
			return service.RemoveOwnLogs(ctx, businessServices.runs, unitLogs, with.reached.logs)
		}
	}
	dispatched := dispatcherOptions(options, businessServices, with)
	dispatched.Agents, dispatched.UnitLogs, dispatched.ChangeFeed = onAgents, unitLogs, options.Leader.Feed(feed)
	return service.NewDispatcher(dispatched)
}

// dispatcherOptions are what the dispatcher is wired to, but for what newDispatcher builds for it.
func dispatcherOptions(options *applicationOptions, businessServices *services, with *dispatching) *service.DispatcherOptions {
	values := options.Execution
	return &service.DispatcherOptions{
		Mender:     with.mender,
		RunService: businessServices.runs, IntakeService: with.intake, ExecutionService: with.executions, AnswerService: with.answers,
		Sandboxes: with.reached.serverSandboxes(), Logs: with.reached.logs, Leadership: options.Leader, Confirm: options.Leader.Confirm, Emitter: options.Emitter,
		Slots: values.runsAtOnce, WaitingDeadline: time.Duration(values.waitingDeadlineSeconds) * time.Second,
		Registerer: options.Metrics, Namespace: server.Namespace,
		Observers: []service.RunObserver{businessServices.figures, businessServices.facts}, SlotsChanged: businessServices.figures.SlotsChanged,
	}
}

// unitLogsOf writes the logs of units runs (B128). Only agents execute such runs, but what the
// record owes is written whatever executes now: a server switched back to M1's executor finds it.
func unitLogsOf(options *applicationOptions, businessServices *services, with *dispatching) (*service.UnitLogService, error) {
	return service.NewUnitLogService(&service.UnitLogServiceOptions{
		RunRepository: businessServices.runRecords, RunUnitRepository: businessServices.unitRecords, Logs: with.reached.logs,
		Emitter: options.Emitter, Leadership: options.Leader, Mender: with.mender,
	})
}

// logServiceOf serves the logs to their readers. Only a server with standbys makes ended logs
// whole after a takeover (B163), with the mender it answers too.
func logServiceOf(options *applicationOptions, businessServices *services, logs *runlog.Logs) (served *service.LogService, mender *service.LogMender, err error) {
	if options.Standbys {
		if mender, err = service.NewLogMender(logs, options.LogSource); err != nil {
			return nil, nil, err
		}
		if options.Publisher != nil {
			mender.TellCopies(options.Publisher)
		}
	}
	served, err = service.NewLogService(&service.LogServiceOptions{
		RunService: businessServices.runs, Units: businessServices.unitViews, Logs: logs, Leadership: options.Leader, Registerer: options.Metrics,
		Namespace: server.Namespace, LogOwed: businessServices.slots.owesLog, SettleSplit: businessServices.slots.settleSplit, Mender: mender,
	})
	return served, mender, err
}

// agentsOf are the dispatcher's Agents of EXECUTION=agent, nil for M1's executor (B80).
func agentsOf(options *applicationOptions, businessServices *services, with *dispatching) (service.Agents, error) {
	if options.Execution.executionMode != executionAgent {
		return nil, nil //nolint:nilnil // nil Agents: M1's executor
	}
	dispatch, err := promisingDispatchOptions(options, businessServices, with)
	if err != nil {
		return nil, err
	}
	return service.NewAgentDispatch(dispatch)
}

// promisingDispatchOptions are agentDispatchOptions with the grace kept in the record.
func promisingDispatchOptions(options *applicationOptions, businessServices *services, with *dispatching) (*service.AgentDispatchOptions, error) {
	promises, err := repository.NewGracePromises(options.Pool, options.Leader.Epoch)
	if err != nil {
		return nil, err
	}
	dispatch := agentDispatchOptions(options, businessServices, with)
	dispatch.GracePromises = promises // with or without standbys: a promise outlives the setting
	return dispatch, nil
}

// agentDispatchOptions are what the dispatch of the agents is wired to.
func agentDispatchOptions(options *applicationOptions, businessServices *services, with *dispatching) *service.AgentDispatchOptions {
	return &service.AgentDispatchOptions{
		AgentHub: businessServices.agents, RunService: businessServices.runs, Logs: with.reached.logs, Emitter: options.Emitter,
		Stages: with.executions, Registerer: options.Metrics, Namespace: server.Namespace, CacheWriters: businessServices.keys,
		Units:      businessServices.units,
		Mender:     with.mender,
		Acquired:   options.Leader.AcquiredAt,
		Assignable: with.catchUp.assignable(),
		LogCopies:  options.LogCopies,
		NoAffinity: !options.Execution.affinity,
		PullWait:   time.Duration(options.Execution.waitingDeadlineSeconds) * time.Second,
	}
}

// newExecutors wires the services that execute a run and that answer one from the record, both
// under one execution policy (B74).
func newExecutors(options *applicationOptions, businessServices *services, reached *clients) (*service.ExecutionService, *service.AnswerService, error) {
	values := options.Execution
	head, tail := reached.logs.Bounds()
	policy := model.ExecutionPolicy{
		Sandbox: reached.sandboxPolicy(), LogHead: head, LogTail: tail, Caches: model.SandboxCaches,
		WorkspaceBytes: values.treeBounds().MaximumBytes, WorkspaceFiles: values.treeBounds().MaximumFiles,
	}.Fingerprint()
	executions, err := service.NewExecutionService(&service.ExecutionServiceOptions{
		RunService: businessServices.runs, Remote: reached.remote, Sandboxes: reached.serverSandboxes(), Logs: reached.logs,
		DataDirectory: values.dataDirectory, ExecutionPolicy: policy, Leadership: options.Leader, Emitter: options.Emitter, Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, nil, err
	}
	// what a run would execute under now: M1's executor, or the connected agents that reported its
	// image (B74, B83)
	executors := answerExecutors(values.executionMode, businessServices.agents, service.ServerExecutors{Images: reached.images(), Policy: policy})
	files, err := blobs.NewStore(filepath.Join(values.dataDirectory, blobs.DirectoryName))
	if err != nil {
		return nil, nil, err
	}
	answers, err := service.NewAnswerService(&service.AnswerServiceOptions{
		Blobs:      files,
		RunService: businessServices.runs, RunRepository: businessServices.runRecords, Remote: reached.remote, Executors: executors,
		Logs: reached.logs, Emitter: options.Emitter, MaximumAge: time.Duration(values.answerMaximumAgeHours) * time.Hour,
		Registerer: options.Metrics, Namespace: server.Namespace,
	})
	return executions, answers, err
}

// answerExecutors are what a queued run would execute under now (B74): M1's executor with
// EXECUTION=server, else the connected agents that reported its image (B83).
func answerExecutors(mode string, agents, server service.Executors) service.Executors {
	if mode == executionServer {
		return server
	}
	return agents
}

// newExecution wires, on the clients, the services that take a push, execute a run and dispatch
// runs, and their controllers, in this order (LAY-002).
func newExecution(options *applicationOptions, businessServices *services, reached *clients, feedErrors func(err error), streams controller.StreamHolder) (*execution, error) {
	values := options.Execution
	if reached.sandboxes != nil {
		if err := reportEngine(reached.sandboxes, options.Emitter, options.Metrics); err != nil {
			return nil, err
		}
	}
	remote, logs := reached.remote, reached.logs
	executions, answers, err := newExecutors(options, businessServices, reached)
	if err != nil {
		return nil, err
	}
	catching, err := newCatchUp(options, businessServices, reached)
	if err != nil {
		return nil, err
	}
	intake, err := newIntake(options, businessServices, reached.remote, executions, catching)
	if err != nil {
		return nil, err
	}
	logService, mender, err := logServiceOf(options, businessServices, logs)
	if err != nil {
		return nil, err
	}
	with := &dispatching{mender: mender, intake: intake, executions: executions, answers: answers, reached: reached, catchUp: catching}
	dispatcher, err := newDispatcher(options, businessServices, with, feedErrors)
	if err != nil {
		return nil, err
	}
	businessServices.slots.dispatcher = dispatcher
	gitController, err := controller.NewGitController(&controller.GitControllerOptions{IntakeService: intake, MaximumPackBytes: int64(values.packMaximumMebibytes) * mebibyte})
	if err != nil {
		return nil, err
	}
	agentObjects, err := newAgentObjects(businessServices.keys, dispatcher, remote, catching.gate())
	if err != nil {
		return nil, err
	}
	agentBlobs, blobsController, err := newAgentBlobs(businessServices, dispatcher, reached.room, options, catching)
	if err != nil {
		return nil, err
	}
	logController, err := controller.NewLogController(&controller.LogControllerOptions{LogService: logService, AllowedOrigins: options.AllowedOrigins, Holder: streams})
	if err != nil {
		return nil, err
	}
	housekeeping, err := newHousekeeping(options, businessServices, with, dispatcher, agentBlobs)
	if err != nil {
		return nil, err
	}
	catching.bind(intake, dispatcher)
	return &execution{git: gitController, objects: agentObjects, blobs: blobsController, logs: logController, dispatcher: dispatcher, housekeeping: housekeeping, catchUp: catching}, nil
}

// housekeepingSettings are the housekeeping options the settings decide: the data directory, the
// retention, the bound of a project's image caches, the total of the files between agents, and whether the server's own executor uses the living projects' caches
// (EXECUTION=server); with agents they are the agents' (B70, B90).
func housekeepingSettings(values executionConfiguration, housekeeping housekeepingConfiguration) service.HousekeepingServiceOptions {
	return service.HousekeepingServiceOptions{
		DataDirectory: values.dataDirectory, Retention: housekeeping.retention(), ServerExecutes: values.executionMode == executionServer,
		CacheProjectMaximumBytes: housekeeping.cacheProjectMaximumBytes(),
		BlobsMaximumBytes:        int64(values.blobsMaximumGibibytes) << 30,
	}
}

// newAgentObjects wires the routes an agent on another host fetches its objects from (B134), on
// what the dispatcher's agents hold.
func newAgentObjects(keys *service.KeyService, holdings service.AgentHoldings, repositories *git.Repositories, gate service.ProjectGate) (*controller.AgentObjectsController, error) {
	objects, err := service.NewAgentObjects(&service.AgentObjectsOptions{KeyService: keys, Holdings: holdings, Repositories: repositories, Gate: gate})
	if err != nil {
		return nil, err
	}
	return controller.NewAgentObjectsController(objects)
}

// newAgentBlobs wires the routes of the files between agents (B144), on what the dispatcher's
// agents hold. options.Publisher, when set, is told of every file put and removed (B166): a sweep of over
// replica.DefaultBacklog removals makes a standby start over with one list, which costs it no
// transfer of what it has.
func newAgentBlobs(businessServices *services, assignments service.AgentAssignments, room *service.RoomLedger, options *applicationOptions, catching *catchingUp) (*service.AgentBlobs, *controller.AgentBlobsController, error) {
	store, err := blobs.NewStore(filepath.Join(options.Execution.dataDirectory, blobs.DirectoryName))
	if err != nil {
		return nil, nil, err
	}
	bounds := model.DefaultBlobBounds()
	bounds.DiskFloor = int64(options.Execution.blobDiskFloorGibibytes) << 30
	agentBlobs, err := service.NewAgentBlobs(&service.AgentBlobsOptions{
		KeyService: businessServices.keys, Assignments: assignments, Record: businessServices.runBlobs, Store: store, Room: room,
		Bounds: bounds, Gate: catching.gate(), Complete: catching.complete(),
	})
	if err != nil {
		return nil, nil, err
	}
	if options.Publisher != nil {
		agentBlobs.Publish(options.Publisher)
	}
	created, err := controller.NewAgentBlobsController(agentBlobs)
	return agentBlobs, created, err
}

// newIntake wires the intake of pushes, with standbys keeping their bodies and behind the
// catch-up's gate.
func newIntake(options *applicationOptions, businessServices *services, remote *git.Repositories, executions *service.ExecutionService, catching *catchingUp) (*service.IntakeService, error) {
	intakeOptions := &service.IntakeServiceOptions{
		RunService: businessServices.runs, Failures: executions, ProjectRepository: businessServices.projectRecords,
		Consolidations: businessServices.housekeepingRecords, Remote: remote, Registerer: options.Metrics, Namespace: server.Namespace,
		WaitingDeadline: time.Duration(options.Execution.waitingDeadlineSeconds) * time.Second, Leadership: options.Leader,
		Origins: businessServices.origins, Gate: catching.gate(),
	}
	if options.Standbys { // B167: all four places or none
		intakeOptions.PushedPacks = businessServices.runRecords
	}
	return service.NewIntakeService(intakeOptions)
}

// newHousekeeping wires the housekeeping pass on what it removes from.
func newHousekeeping(options *applicationOptions, businessServices *services, with *dispatching, dispatcher *service.Dispatcher, files *service.AgentBlobs) (*service.HousekeepingService, error) {
	reached, executions := with.reached, with.executions
	housekeepingOptions := housekeepingSettings(options.Execution, options.Housekeeping)
	housekeepingOptions.Record, housekeepingOptions.Remote, housekeepingOptions.Sandboxes = businessServices.housekeepingRecords, reached.remote, reached.serverSandboxes()
	housekeepingOptions.ExecutionService, housekeepingOptions.Logs, housekeepingOptions.Reconciled = executions, reached.logs, dispatcher.AwaitReconciled
	housekeepingOptions.Room, housekeepingOptions.Registerer, housekeepingOptions.Namespace = reached.room, options.Metrics, server.Namespace
	housekeepingOptions.Blobs = files
	if options.Standbys {
		housekeepingOptions.PushedPacks = businessServices.runRecords
	}
	if options.Publisher != nil {
		housekeepingOptions.Copies = options.Publisher
	}
	return service.NewHousekeepingService(&housekeepingOptions)
}
