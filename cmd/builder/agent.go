package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/config/v2"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/relay"
	"github.com/govengers/builder/internal/agent/socket"
	"github.com/govengers/builder/internal/imagecache"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/probe"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/workspace"
)

// agentUsage is the agent's command line: no argument runs the agent, `probe` checks a running one.
const agentUsage = "usage: builder agent [probe]"

// exitStopped is the exit code of an agent stopped by SIGTERM or an interrupt, 128 plus SIGTERM:
// not 0, so that `restart: on-failure` starts the agent again after a reboot of its host.
const exitStopped = 128 + int(syscall.SIGTERM)

// agentExitCode is the exit code of an agent that ran: 0 only after a drain, which `restart:
// on-failure` does not start again.
func agentExitCode(drained bool, err error) int {
	switch {
	case err != nil:
		return 1
	case drained:
		return 0
	}
	return exitStopped
}

// agentProbeTimeout bounds one health check of a container runtime (compose healthcheck).
const agentProbeTimeout = 3 * time.Second

// runAgent is `builder agent` (design B80): the agent of this host, until SIGTERM or drained; `builder agent
// probe` asks a running agent's /api/ready (B101).
func runAgent(arguments []string, stderr io.Writer) int {
	switch {
	case len(arguments) == 0:
		drained, err := serveAgent()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "builder agent: %v\n", err) // nowhere else to report it
		}
		return agentExitCode(drained, err)
	case len(arguments) == 1 && arguments[0] == "probe":
		return probeAgent(stderr, agentProbeTimeout)
	case len(arguments) > 0 && arguments[0] == hostshare.SupervisorCommand:
		// internal: the agent's own supervisor of one fetch (B117 (6)), never named in the usage
		return hostshare.Supervise(arguments[1:], os.Stdin, stderr)
	default:
		_, _ = fmt.Fprintln(stderr, agentUsage)
		return 2
	}
}

// agentSettings are the agent's settings of W8e so far (B101).
type agentSettings struct {
	dataDirectory  string
	metricsAddress string
	serverURL      string
	key            string
	// runtime is what runs the sandboxes: model.RuntimeDocker or -Kubernetes (B156).
	runtime                string
	dockerSocket           string
	cluster                clusterSettings
	runsAtOnce             int
	projects               model.AgentProjects // PROJECTS, B158
	sandboxCPUs            int
	sandboxMemoryMebibytes int
	sandboxProcesses       int
	sandboxTmpfsMebibytes  int
	// cacheProjectMaximumGibibytes bounds each project's image caches on the agent (B70, B90),
	// cacheProjectMaximumBytes in bytes once checked.
	cacheProjectMaximumGibibytes int
	cacheProjectMaximumBytes     int64
	agentImage                   string
	cgroupRoot                   string
	unitGoAMD64                  string
	unitGoARM64                  string
	// unitOutputsGibibytes bounds a build's outputs the agent copies (B123).
	unitOutputsGibibytes int
	// objectsFrom is where the store's fetches read: objectsDirectory or objectsServer (B134).
	objectsFrom string
	// architecture is what the hello names, from the two levels and this host (B130).
	architecture protocol.Architecture
	// diskLowGibibytes is the free space under which the agent gives way, 0 for never.
	diskLowGibibytes int
	// diskFloorGibibytes is the free space under which it drops all it can do without.
	diskFloorGibibytes int
	// cacheMaximumGibibytes bounds the caches of all projects together, 0 for no bound.
	cacheMaximumGibibytes int
	// login is the account of the one registry the agent pulls from with it (B145), or empty.
	login engine.Login
	// dockerVolumeDirectory is a directory on the volume of Docker's images (B145), or empty.
	dockerVolumeDirectory string
}

// metricsAddressSetting is the agent's internal listener (MET-001), which the probe reads alone.
func metricsAddressSetting(into *string) config.Value {
	return config.String("METRICS_ADDRESS").Default(":9091").Into(into)
}

// runtimeSetting is what runs the sandboxes, read first and alone: it says which settings the agent has.
func runtimeSetting(into *string) config.Value {
	return config.String("RUNTIME").Default("docker").Into(into)
}

// checkBounds checks the settings that are counts and bounds.
func (s *agentSettings) checkBounds() error {
	if s.runsAtOnce < 1 || s.sandboxCPUs < 1 || s.sandboxMemoryMebibytes < 1 || s.sandboxProcesses < 1 || s.unitOutputsGibibytes < 1 {
		return errors.New("RUNS_AT_ONCE, SANDBOX_CPUS, SANDBOX_MEMORY_MEBIBYTES, SANDBOX_PROCESSES and " +
			"UNIT_OUTPUTS_MAXIMUM_GIBIBYTES must be at least 1")
	}
	if s.runtime == model.RuntimeKubernetes {
		if err := s.cluster.parseCPURequest(s.sandboxCPUs); err != nil {
			return err
		}
	}
	const maximum = 1 << 20
	if s.diskLowGibibytes < 0 || s.diskLowGibibytes > maximum || s.cacheMaximumGibibytes < 0 || s.cacheMaximumGibibytes > maximum {
		return errors.New("DISK_LOW_GIBIBYTES and CACHE_TOTAL_MAXIMUM_GIBIBYTES must be 0 to 1048576")
	}
	if s.diskFloorGibibytes < 0 || s.diskFloorGibibytes > 0 && s.diskFloorGibibytes >= s.diskLowGibibytes {
		return errors.New("DISK_FLOOR_GIBIBYTES must be 0 or under DISK_LOW_GIBIBYTES")
	}
	return nil
}

// loadAgentSettings reads the agent's settings from the environment (CFG-006).
func loadAgentSettings() (*agentSettings, error) {
	var (
		values   agentSettings
		password string // held as a Secret from here on
		projects string // parsed below
	)
	if err := config.LoadConfigWithOptions([]config.Value{runtimeSetting(&values.runtime)}, nil); err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	// one load of all of them: config.Print shows the last one's
	declared := []config.Value{
		config.String("DATA_DIRECTORY").Default("/var/lib/builder").Into(&values.dataDirectory), // the shared root of B80
		metricsAddressSetting(&values.metricsAddress),
		config.String("BUILDER_URL").NotEmpty().Into(&values.serverURL),
		config.String("BUILDER_AGENT_KEY").NotEmpty().Sensitive().Into(&values.key),
		config.String("OBJECTS_FROM").Default("directory").Into(&values.objectsFrom), // B134: server for an agent on another host
		runtimeSetting(&values.runtime),
		config.String("DOCKER_SOCKET").Default("/var/run/docker.sock").Into(&values.dockerSocket),
		config.Int("RUNS_AT_ONCE").Default(4).Into(&values.runsAtOnce),
		config.String("PROJECTS").Default("").Into(&projects), // the only projects the agent takes, B158
		config.Int("SANDBOX_CPUS").Default(4).Into(&values.sandboxCPUs),
		config.Int("SANDBOX_MEMORY_MEBIBYTES").Default(8192).Into(&values.sandboxMemoryMebibytes),
		config.Int("SANDBOX_PROCESSES").Default(4096).Into(&values.sandboxProcesses),
		config.Int("SANDBOX_TMPFS_MEBIBYTES").Default(4096).Into(&values.sandboxTmpfsMebibytes),              // B90: model.DefaultSandboxTmpfsMebibytes, a literal for the deployment check
		config.Int("CACHE_PROJECT_MAXIMUM_GIBIBYTES").Default(10).Into(&values.cacheProjectMaximumGibibytes), // B70's bound, per project
		config.String("CGROUP_ROOT").Default("/sys/fs/cgroup").Into(&values.cgroupRoot),                      // the host's, read-only (B88)
		config.String("AGENT_IMAGE").NotEmpty().Into(&values.agentImage),                                     // the agent's own image, B88's cgroup probe
		config.String("UNIT_GOAMD64").Default("v1").Into(&values.unitGoAMD64),                                // the unit binaries' level on amd64, B130
		config.String("UNIT_GOARM64").Default("v8.0").Into(&values.unitGoARM64),                              // and on arm64
		config.Int("UNIT_OUTPUTS_MAXIMUM_GIBIBYTES").Default(4).Into(&values.unitOutputsGibibytes),           // a build's outputs, B123
		config.Int("DISK_LOW_GIBIBYTES").Default(0).Into(&values.diskLowGibibytes),                           // free space under which no new run, 0: never
		config.Int("DISK_FLOOR_GIBIBYTES").Default(0).Into(&values.diskFloorGibibytes),                       // free space under which all unused goes, 0: never
		config.Int("CACHE_TOTAL_MAXIMUM_GIBIBYTES").Default(0).Into(&values.cacheMaximumGibibytes),           // all projects' caches together, 0: no bound
	}
	if values.runtime == model.RuntimeKubernetes {
		declared = append(declared, values.cluster.settings()...)
	} else { // the agent pulls with Docker alone; a cluster's kubelet pulls (B145)
		declared = append(declared,
			config.String("REGISTRY").Default("").Into(&values.login.Registry), // the registry the login is for, B145
			config.String("REGISTRY_USER").Default("").Into(&values.login.User),
			config.String("REGISTRY_PASSWORD").Default("").Sensitive().Into(&password),
			config.String("DOCKER_VOLUME_DIRECTORY").Default("").Into(&values.dockerVolumeDirectory)) // on the volume of Docker's images, B145
	}
	err := config.LoadConfigWithOptions(declared, nil)
	if err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	values.login.Password = engine.NewSecret(password)
	if values.projects, err = model.ParseAgentProjects(projects); err != nil {
		return nil, fmt.Errorf("the agent's settings: PROJECTS: %w", err)
	}
	if err := values.checkRuntimeSettings(); err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	if err := values.checkBounds(); err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	if values.objectsFrom != objectsDirectory && values.objectsFrom != objectsServer {
		return nil, fmt.Errorf("the agent's settings: OBJECTS_FROM is %q, not %s or %s", values.objectsFrom, objectsDirectory, objectsServer)
	}
	if err := model.CheckSandboxTmpfs(int64(values.sandboxTmpfsMebibytes)*mebibyte, int64(values.sandboxMemoryMebibytes)*mebibyte); err != nil {
		return nil, fmt.Errorf("the agent's settings: SANDBOX_TMPFS_MEBIBYTES is %d, SANDBOX_MEMORY_MEBIBYTES %d: %w",
			values.sandboxTmpfsMebibytes, values.sandboxMemoryMebibytes, err)
	}
	if values.cacheProjectMaximumBytes, err = imagecache.ProjectMaximumBytes(values.cacheProjectMaximumGibibytes); err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	if err := checkLogin(values.login); err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	if values.dockerVolumeDirectory != "" && !filepath.IsAbs(values.dockerVolumeDirectory) {
		return nil, fmt.Errorf("the agent's settings: DOCKER_VOLUME_DIRECTORY is %q, no absolute path", values.dockerVolumeDirectory)
	}
	// before the lock: a level the host cannot run, or Go does not read, takes no directory
	if values.architecture, err = agent.HostArchitecture(values.unitGoAMD64, values.unitGoARM64); err != nil {
		return nil, err
	}
	return &values, nil
}

// checkLogin refuses half a registry login, and a REGISTRY that is no bare host as image
// references name it: such a login would never be sent.
func checkLogin(login engine.Login) error {
	if login.Empty() {
		return nil
	}
	if login.Registry == "" || login.User == "" || login.Password.Value() == "" {
		return errors.New("REGISTRY, REGISTRY_USER and REGISTRY_PASSWORD are set together or not at all")
	}
	if host, named := engine.RegistryOf(login.Registry + "/image"); !named || host != login.Registry {
		return errors.New("REGISTRY is a host, with its port if any, as image references name it: registry.example.com")
	}
	return nil
}

// limits are the sandboxes' limits as the hello names them, the tmpfs among them (B83, B90): the
// executor creates every sandbox with them, and the leader's policy of the agent's runs reads them.
func (s *agentSettings) limits() protocol.Limits {
	return protocol.Limits{
		CPUs: float64(s.sandboxCPUs), Memory: int64(s.sandboxMemoryMebibytes) * mebibyte, Processes: s.sandboxProcesses,
		Tmpfs: int64(s.sandboxTmpfsMebibytes) * mebibyte,
	}
}

// host puts what the settings say of the agent into its host's options.
func (s *agentSettings) host(options *agent.HostOptions) *agent.HostOptions {
	options.ServerURL, options.Key, options.Runs = s.serverURL, s.key, s.runsAtOnce
	options.Limits, options.Projects, options.Architecture = s.limits(), s.projects, s.architecture
	options.RuntimeName, options.DiskLowBytes = s.runtime, int64(s.diskLowGibibytes)<<30
	options.DiskFloorBytes = int64(s.diskFloorGibibytes) << 30
	options.CacheMaximumBytes = int64(s.cacheMaximumGibibytes) << 30
	return options
}

// The values of OBJECTS_FROM.
const (
	objectsDirectory = "directory"
	objectsServer    = "server"
)

// mebibyte is the bytes of a MiB.
const mebibyte = 1 << 20

// serveAgent wires the agent and runs it until SIGTERM or an interrupt, or until it is drained
// (SIGUSR1); drained says that a drain was completed, not cut short. With RUNTIME=kubernetes a
// drained agent stays until SIGTERM (B153).
func serveAgent() (drained bool, err error) {
	signalled, release := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer release()
	emitter := wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: os.Stderr})
	ctx, drain, ended := drainOnSignal(signalled, sayDrainSignal(emitter))
	defer ended()
	values, err := loadAgentSettings()
	if err != nil {
		return false, err
	}
	config.Print()
	registry := telemetry.NewRegistry()
	agentDirectory := filepath.Join(values.dataDirectory, "agent")
	logs, err := runlog.New(&runlog.Options{DataDirectory: agentDirectory}) // <data>/agent/runs/<assignment>/log (B89)
	logged := &runLogs{logs: logs}
	if err != nil {
		return false, err
	}
	home := filepath.Join(agentDirectory, "home") // every git process's, empty (B111)
	objects, err := objectStore(home, values, registry)
	if err != nil {
		return false, err
	}
	bounds := &checkout.Bounds{} // each welcome's (B82), read by every checkout
	workspaces, err := checkout.New(&checkout.Options{Store: objects, Home: home, Bounds: bounds})
	if err != nil {
		return false, err
	}
	sandboxes, err := sandboxRuntimeOf(values, registry, emitter)
	if err != nil {
		return false, err
	}
	host, err := agent.NewHost(values.host(&agent.HostOptions{
		Runtime:        sandboxes.client,
		AgentDirectory: agentDirectory, DockerVolumeDirectory: values.dockerVolumeDirectory,
		Version: version, Drain: drain, Emitter: emitter, Registerer: registry, Namespace: "builder", WorkspaceBounds: bounds,
		Executions: executionsOf(values, sandboxes, logged, workspaces, observers{emitter: emitter, registerer: registry, objects: objects}),
		Store:      agent.NewFileStore(agentDirectory, emitter),
		Relay:      relayOf(logged, registry, emitter),
	}))
	if err != nil {
		return false, err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", values.metricsAddress)
	if err != nil {
		return false, fmt.Errorf("listen on METRICS_ADDRESS %s: %w", values.metricsAddress, err)
	}
	running, err := agent.New(&agent.Options{
		DataDirectory: values.dataDirectory, MetricsListener: listener, Registry: registry, Emitter: emitter, Version: version,
		Checks: host.Checks(), Start: host.Start,
	})
	if err != nil {
		_ = listener.Close() // the wiring is the error to report
		return false, err
	}
	err = running.Run(ctx)
	return host.Drained(), err
}

// drainOnSignal answers the agent's context and its drain: the first SIGUSR1 closes drain, and
// every further one does nothing, so a tool that signals twice cannot end a draining or drained
// agent, which its StatefulSet would start again (B153). said hears each signal, repeated for a
// further one. ended releases the signal.
func drainOnSignal(parent context.Context, said func(repeated bool)) (ctx context.Context, drain <-chan struct{}, ended func()) {
	ctx, cancel := context.WithCancel(parent)
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGUSR1)
	asked, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }() // CON-001: a panic here only loses the drain
		for repeated := false; ; repeated = true {
			select {
			case <-signals:
			case <-ctx.Done():
				return
			}
			if !repeated {
				close(asked)
			}
			said(repeated)
		}
	}()
	return ctx, asked, func() {
		signal.Stop(signals)
		cancel()
		<-done
	}
}

// sayDrainSignal emits the event of a SIGUSR1 the agent got.
func sayDrainSignal(emitter wideevent.Emitter) func(repeated bool) {
	return func(repeated bool) {
		we := wideevent.Begin(emitter, "agent.drain_signal")
		defer we.Emit()
		we.Bool("agent.drain_signal.repeated", repeated).Success()
	}
}

// executionsOf builds the agent's executions once it holds its directory and knows its instance:
// its file system refused when it takes two names for one (the workspace writer's package
// comment), its runner installed (B87), W8f's executor on the runtime's client with the evidence
// that runtime has (B88, B148) and W9a's workspaces, each sandbox under limits, each run's objects fetched first,
// their pins removed in the background (B92).
func executionsOf(
	values *agentSettings, runtime sandboxRuntime, logged *runLogs, workspaces execute.Checkout, observed observers,
) func(context.Context, agent.Identity, containers.Runtime) (agent.Executions, error) {
	unpins := agent.NewUnpinner(observed.objects, observed.emitter)
	// A store that lacks objects is repaired (B146), then the run's pin goes, in the background (B92).
	checkout := agent.UnpinningCheckout(unpins, agent.RepairingCheckout(observed.objects, workspaces))
	limits := values.limits()
	return func(shutdown context.Context, identity agent.Identity, sandboxes containers.Runtime) (agent.Executions, error) {
		agentDirectory := filepath.Join(values.dataDirectory, "agent")
		if err := workspace.RequireExactNames(agentDirectory); err != nil {
			return nil, err
		}
		// Here, not at the store's making: the agent holds its data directory now (B82).
		if err := observed.objects.Load(); err != nil {
			return nil, err
		}
		binaries, err := unitBinaries(values, agentDirectory)
		if err != nil {
			return nil, err
		}
		runner, err := agent.InstallRunner(agentDirectory, version)
		if err != nil {
			return nil, err
		}
		executor, err := execute.New(execute.Options{
			DataDirectory: values.dataDirectory, Instance: identity.Instance.String(), RunnerBinary: runner, Runtime: sandboxes,
			Cgroups: runtime.cgroups, Evidence: runtime.evidence, RuntimeVolume: values.dockerVolumeDirectory, Logs: logged.logs, Logged: logged, Checkout: checkout, Shutdown: shutdown, Emitter: observed.emitter,
			Registerer: observed.registerer, Namespace: "builder", CacheProjectMaximumBytes: values.cacheProjectMaximumBytes,
		})
		if err != nil {
			return nil, err
		}
		files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{ServerURL: values.serverURL, Key: values.key})
		if err != nil {
			return nil, err
		}
		return agent.ExecutionsOf(agent.ExecutionsOptions{
			Files:    files,
			Executor: executor, Runtime: sandboxes, Objects: observed.objects, Unpins: unpins, Binaries: binaries, Limits: limits,
			TmpfsBytes: limits.Tmpfs, ProbeImage: values.agentImage,
			Architecture: values.architecture, BuildOutputsBytes: int64(values.unitOutputsGibibytes) << 30, Emitter: observed.emitter,
		}), nil
	}
}

// unitBinaries are the units' test binaries on the agent's host (B143), moved through the server's
// files; read while the agent holds its directory.
func unitBinaries(values *agentSettings, agentDirectory string) (*hostshare.Binaries, error) {
	files, err := hostshare.NewServerFiles(&hostshare.ServerFilesOptions{ServerURL: values.serverURL, Key: values.key})
	if err != nil {
		return nil, err
	}
	binaries, err := hostshare.NewBinaries(&hostshare.BinariesOptions{Directory: filepath.Join(agentDirectory, "binaries"), Files: files})
	if err != nil {
		return nil, err
	}
	return binaries, binaries.Load()
}

// objectStore is the agent's store of the runs' objects (B80, B92), its git processes in home, an
// empty home of their own below the agent's directory, fed from OBJECTS_FROM (B134).
func objectStore(home string, values *agentSettings, registry prometheus.Registerer) (*hostshare.Store, error) {
	if err := os.MkdirAll(home, 0o750); err != nil {
		return nil, fmt.Errorf("create the git processes' home: %w", err)
	}
	var source hostshare.Source // nil: the server's repositories below the data directory
	if values.objectsFrom == objectsServer {
		var err error
		if source, err = hostshare.NewServerSource(&hostshare.ServerSourceOptions{ServerURL: values.serverURL, Key: values.key}); err != nil {
			return nil, err
		}
	}
	return hostshare.New(&hostshare.Options{DataDirectory: values.dataDirectory, Home: home, Registerer: registry, Namespace: "builder", Source: source})
}

// observers are where the agent's parts say what they do, its wide events and its metrics, and
// the agent's object store its executions fetch into (B92).
type observers struct {
	emitter    wideevent.Emitter
	registerer prometheus.Registerer
	objects    hostshare.Objects
}

// runLogs are the runs' logs the executor writes and the relay copies (B89): one runlog.Logs, since a
// copy wakes only through the Logs its writer writes through, and the executor's word of each pair's
// log, handed to the relay once the host built it on its socket, before any execution starts.
type runLogs struct {
	logs  *runlog.Logs
	relay atomic.Pointer[relay.Relay]
}

func (r *runLogs) Opened(run uuid.UUID, fence int64) {
	if built := r.relay.Load(); built != nil {
		built.Opened(run, fence)
	}
}

func (r *runLogs) Ended(run uuid.UUID, fence int64, size int64) {
	if built := r.relay.Load(); built != nil {
		built.Ended(run, fence, size)
	}
}

// relayOf builds the log relay (B89) on the agent's socket, over the executor's logs: a follower
// wakes only through the Logs its writer writes through. A relay that cannot be built (its metric
// refused) leaves the agent without one, said on a wide event: the leader then waits out B89's
// bound for every log.
func relayOf(logged *runLogs, registerer prometheus.Registerer, emitter wideevent.Emitter) func(sender *socket.Socket) agent.Relay {
	return func(sender *socket.Socket) agent.Relay {
		built, err := relay.New(relay.Options{Logs: logged.logs, Sender: sender, Emitter: emitter, Registerer: registerer, Namespace: "builder"})
		if err != nil {
			wideevent.Begin(emitter, "agent.relay").Failure(err).Emit()
			return nil
		}
		logged.relay.Store(built)
		return built
	}
}

// probeAgent asks the agent in the same container for /api/ready and answers the exit code: 0 when it
// answers 200 within timeout, 1 otherwise with the reason on stderr. It reads METRICS_ADDRESS alone
// from the environment only, never a .env file: the probe judges the agent as it runs.
func probeAgent(stderr io.Writer, timeout time.Duration) int {
	var metricsAddress string
	err := config.LoadConfigWithOptions([]config.Value{metricsAddressSetting(&metricsAddress)}, &config.LoadConfigOptions{DisableDotEnv: true})
	if err == nil {
		err = probe.Ready("METRICS_ADDRESS", metricsAddress, health.ReadinessRoute, timeout)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "builder agent probe:", err)
		return 1
	}
	return 0
}
