package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/govengers/config/v2"
)

// probeTimeout bounds one health check of a container runtime (compose healthcheck).
const probeTimeout = 3 * time.Second

// probe is `server probe`: it asks the server in the same container for /api/ready and returns the
// exit code, 0 when the server answers 200 within timeout and 1 otherwise, with the reason on
// stderr. The runtime image has no shell and no curl (DEP-003), so a compose healthcheck runs the
// binary itself (deploy/compose). It reads only LISTEN_ADDRESS from the environment, never a .env
// file: the probe must judge the server as it runs, not a file beside it.
func probe(stderr io.Writer, timeout time.Duration) int {
	var listenAddress string
	err := config.LoadConfigWithOptions([]config.Value{
		config.String("LISTEN_ADDRESS").Default(":8080").Into(&listenAddress),
	}, &config.LoadConfigOptions{DisableDotEnv: true})
	if err == nil {
		err = checkReady(listenAddress, timeout)
	}
	if err != nil {
		fmt.Fprintln(stderr, "probe:", err)
		return 1
	}
	return 0
}

// checkReady fails unless the readiness endpoint behind listenAddress answers 200 within timeout.
func checkReady(listenAddress string, timeout time.Duration) error {
	url, err := readinessURL(listenAddress)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s answered %s", url, response.Status)
	}
	return nil
}

// readinessURL is the readiness endpoint behind LISTEN_ADDRESS, on loopback when the server
// listens on every interface.
func readinessURL(listenAddress string) (string, error) {
	host, port, err := net.SplitHostPort(listenAddress)
	if err != nil {
		return "", fmt.Errorf("LISTEN_ADDRESS %q: %w", listenAddress, err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + "/api/ready", nil
}
