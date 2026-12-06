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
	"syscall"
	"time"

	"github.com/govengers/config/v2"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/agent/checkout"
	"github.com/govengers/builder/internal/agent/engine"
	"github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/agent/hostshare"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/probe"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/workspace"
)

// agentUsage is the agent's command line: no argument runs the agent, `probe` checks a running one.
const agentUsage = "usage: builder agent [probe]"

// agentProbeTimeout bounds one health check of a container runtime (compose healthcheck).
const agentProbeTimeout = 3 * time.Second

// runAgent is `builder agent` (design B80): the agent of this host, until SIGTERM; `builder agent
// probe` asks a running agent's /api/ready (B101).
func runAgent(arguments []string, stderr io.Writer) int {
	switch {
	case len(arguments) == 0:
		if err := serveAgent(); err != nil {
			_, _ = fmt.Fprintf(stderr, "builder agent: %v\n", err) // nowhere else to report it
			return 1
		}
		return 0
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
	dataDirectory          string
	metricsAddress         string
	serverURL              string
	key                    string
	dockerSocket           string
	runsAtOnce             int
	sandboxCPUs            int
	sandboxMemoryMebibytes int
	sandboxProcesses       int
	agentImage             string
	cgroupRoot             string
}

// metricsAddressSetting is the agent's internal listener (MET-001), which the probe reads alone.
func metricsAddressSetting(into *string) config.Value {
	return config.String("METRICS_ADDRESS").Default(":9091").Into(into)
}

// loadAgentSettings reads the agent's settings from the environment (CFG-006).
func loadAgentSettings() (*agentSettings, error) {
	var values agentSettings
	err := config.LoadConfigWithOptions([]config.Value{
		config.String("DATA_DIRECTORY").Default("/var/lib/builder").Into(&values.dataDirectory), // the shared root of B80
		metricsAddressSetting(&values.metricsAddress),
		config.String("BUILDER_URL").NotEmpty().Into(&values.serverURL),
		config.String("BUILDER_AGENT_KEY").NotEmpty().Sensitive().Into(&values.key),
		config.String("DOCKER_SOCKET").Default("/var/run/docker.sock").Into(&values.dockerSocket),
		config.Int("RUNS_AT_ONCE").Default(4).Into(&values.runsAtOnce),
		config.Int("SANDBOX_CPUS").Default(4).Into(&values.sandboxCPUs),
		config.Int("SANDBOX_MEMORY_MEBIBYTES").Default(8192).Into(&values.sandboxMemoryMebibytes),
		config.Int("SANDBOX_PROCESSES").Default(4096).Into(&values.sandboxProcesses),
		config.String("CGROUP_ROOT").Default("/sys/fs/cgroup").Into(&values.cgroupRoot), // the host's, read-only (B88)
		config.String("AGENT_IMAGE").NotEmpty().Into(&values.agentImage),                // the agent's own image, B88's cgroup probe
	}, nil)
	if err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	if values.runsAtOnce < 1 || values.sandboxCPUs < 1 || values.sandboxMemoryMebibytes < 1 || values.sandboxProcesses < 1 {
		return nil, errors.New("the agent's settings: RUNS_AT_ONCE, SANDBOX_CPUS, SANDBOX_MEMORY_MEBIBYTES and SANDBOX_PROCESSES must be at least 1")
	}
	return &values, nil
}

// mebibyte is the bytes of a MiB.
const mebibyte = 1 << 20

// serveAgent wires the agent and runs it until SIGTERM or an interrupt.
func serveAgent() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	values, err := loadAgentSettings()
	if err != nil {
		return err
	}
	config.Print()
	emitter := wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: os.Stderr})
	registry := telemetry.NewRegistry()
	agentDirectory := filepath.Join(values.dataDirectory, "agent")
	logs, err := runlog.New(&runlog.Options{DataDirectory: agentDirectory}) // <data>/agent/runs/<run>/log (B89)
	if err != nil {
		return err
	}
	limits := protocol.Limits{
		CPUs: float64(values.sandboxCPUs), Memory: int64(values.sandboxMemoryMebibytes) * mebibyte, Processes: values.sandboxProcesses,
	}
	bounds := &checkout.Bounds{} // each welcome's (B82), read by every checkout
	host, err := agent.NewHost(&agent.HostOptions{
		ServerURL: values.serverURL, Key: values.key, DockerSocket: values.dockerSocket, Runs: values.runsAtOnce, Limits: limits,
		Version: version, Emitter: emitter, Registerer: registry, Namespace: "builder", WorkspaceBounds: bounds,
		Executions: executionsOf(&executionsOptions{values: values, limits: limits, logs: logs, bounds: bounds, registerer: registry, emitter: emitter}),
		Store:      agent.NewFileStore(agentDirectory, emitter),
	})
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", values.metricsAddress)
	if err != nil {
		return fmt.Errorf("listen on METRICS_ADDRESS %s: %w", values.metricsAddress, err)
	}
	running, err := agent.New(&agent.Options{
		DataDirectory: values.dataDirectory, MetricsListener: listener, Registry: registry, Emitter: emitter, Version: version,
		Checks: host.Checks(), Start: host.Start,
	})
	if err != nil {
		_ = listener.Close() // the wiring is the error to report
		return err
	}
	return running.Run(ctx)
}

// executionsOf builds the agent's executions once it holds its directory and knows its instance:
// its runner installed (B87), W8f's executor on the runtime's client with the host's cgroups
// (B88) and W9a's workspaces checked out of the agent's object store (B92) within the bounds the
// welcomes name, each sandbox under limits.
func executionsOf(options *executionsOptions) func(context.Context, agent.Identity, *engine.Engine) (agent.Executions, error) {
	return func(shutdown context.Context, identity agent.Identity, runtime *engine.Engine) (agent.Executions, error) {
		agentDirectory := filepath.Join(options.values.dataDirectory, "agent")
		runner, err := agent.InstallRunner(agentDirectory, version)
		if err != nil {
			return nil, err
		}
		workspaces, err := checkoutOf(options.values.dataDirectory, options.bounds, options.registerer)
		if err != nil {
			return nil, err
		}
		executor, err := execute.New(execute.Options{
			DataDirectory: options.values.dataDirectory, Instance: identity.Instance.String(), RunnerBinary: runner, Runtime: runtime,
			Cgroups: execute.Cgroups{Root: options.values.cgroupRoot}, Logs: options.logs, Checkout: workspaces, Shutdown: shutdown, Emitter: options.emitter,
		})
		if err != nil {
			return nil, err
		}
		return agent.ExecutionsOf(executor, runtime, options.limits, options.values.agentImage), nil
	}
}

// executionsOptions are what executionsOf builds the executions of: the agent's settings, each
// sandbox's limits, the runs' logs, the welcomes' bounds of a workspace, the registry and the
// emitter.
type executionsOptions struct {
	values     *agentSettings
	limits     protocol.Limits
	logs       *runlog.Logs
	bounds     *checkout.Bounds
	registerer prometheus.Registerer
	emitter    wideevent.Emitter
}

// checkoutOf is W9a's checkout over the agent's object store (B80, B92), refused on a file system
// that takes two names for one (the workspace writer's package comment); every git process of
// both runs in <data>/agent/home, an empty home of the agent's own (B111).
func checkoutOf(dataDirectory string, bounds *checkout.Bounds, registerer prometheus.Registerer) (execute.Checkout, error) {
	agentDirectory := filepath.Join(dataDirectory, "agent")
	if err := workspace.RequireExactNames(agentDirectory); err != nil {
		return nil, err
	}
	home := filepath.Join(agentDirectory, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, fmt.Errorf("create the agent's git home: %w", err)
	}
	store, err := hostshare.New(&hostshare.Options{DataDirectory: dataDirectory, Home: home, Registerer: registerer, Namespace: "builder"})
	if err != nil {
		return nil, err
	}
	return checkout.New(&checkout.Options{Store: store, Home: home, Bounds: bounds})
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
