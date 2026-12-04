package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/govengers/config/v2"
	"github.com/govengers/telemetry"
	"github.com/govengers/telemetry/health"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent"
	"github.com/govengers/builder/internal/probe"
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
	default:
		_, _ = fmt.Fprintln(stderr, agentUsage)
		return 2
	}
}

// agentSettings are the agent's settings of W8e so far (B101).
type agentSettings struct {
	dataDirectory  string
	metricsAddress string
}

// loadAgentSettings reads the agent's settings from the environment (CFG-006); options are
// go-config's.
func loadAgentSettings(options *config.LoadConfigOptions) (*agentSettings, error) {
	var values agentSettings
	err := config.LoadConfigWithOptions([]config.Value{
		config.String("DATA_DIRECTORY").Default("/var/lib/builder").Into(&values.dataDirectory), // the shared root of B80
		config.String("METRICS_ADDRESS").Default(":9091").Into(&values.metricsAddress),          // the internal listener (MET-001)
	}, options)
	if err != nil {
		return nil, fmt.Errorf("the agent's settings: %w", err)
	}
	return &values, nil
}

// serveAgent wires the agent and runs it until SIGTERM or an interrupt.
func serveAgent() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	values, err := loadAgentSettings(nil)
	if err != nil {
		return err
	}
	config.Print()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", values.metricsAddress)
	if err != nil {
		return fmt.Errorf("listen on METRICS_ADDRESS %s: %w", values.metricsAddress, err)
	}
	running, err := agent.New(&agent.Options{
		DataDirectory: values.dataDirectory, MetricsListener: listener, Registry: telemetry.NewRegistry(),
		Emitter: wideevent.NewJSONEmitter(&wideevent.JSONEmitterOptions{Writer: os.Stderr}), Version: version,
		// B101: ready once the socket is up; the socket comes with W8e's socket client.
		Checks: map[string]health.Check{"server": func(context.Context) error { return errNotConnected }},
	})
	if err != nil {
		_ = listener.Close() // the wiring is the error to report
		return err
	}
	return running.Run(ctx)
}

// errNotConnected is the readiness of an agent without a connection to the server.
var errNotConnected = errors.New("no connection to the server")

// probeAgent asks the agent in the same container for /api/ready and answers the exit code: 0 when it
// answers 200 within timeout, 1 otherwise with the reason on stderr. It reads the agent's settings
// from the environment only, never a .env file: the probe judges the agent as it runs.
func probeAgent(stderr io.Writer, timeout time.Duration) int {
	values, err := loadAgentSettings(&config.LoadConfigOptions{DisableDotEnv: true})
	if err == nil {
		err = probe.Ready("METRICS_ADDRESS", values.metricsAddress, health.ReadinessRoute, timeout)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "builder agent probe:", err)
		return 1
	}
	return 0
}
