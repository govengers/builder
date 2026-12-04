package main

import (
	"fmt"
	"io"
	"time"

	"github.com/govengers/config/v2"
	"github.com/govengers/telemetry/health"

	readinessprobe "github.com/govengers/builder/internal/probe"
)

// probeTimeout bounds one health check of a container runtime (compose healthcheck).
const probeTimeout = 3 * time.Second

// probe is `server probe`: it asks the server in the same container for /api/ready and returns the
// exit code, 0 when the server answers 200 within timeout and 1 otherwise, with the reason on
// stderr. The runtime image has no shell and no curl (DEP-003), so a compose healthcheck runs the
// binary itself (deploy/compose). It reads the server's own configuration (CFG-006) from the
// environment only, never a .env file: the probe judges the server as it runs, not a file beside it.
func probe(stderr io.Writer, timeout time.Duration) int {
	values, err := loadConfiguration(&config.LoadConfigOptions{DisableDotEnv: true})
	if err == nil {
		err = readinessprobe.Ready("LISTEN_ADDRESS", values.listenAddress, health.ReadinessRoute, timeout)
	}
	if err != nil {
		fmt.Fprintln(stderr, "probe:", err)
		return 1
	}
	return 0
}
