package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/govengers/config/v2"
)

// probeTimeout bounds one health check of a container runtime (compose healthcheck).
const probeTimeout = 3 * time.Second

// probe is `server probe`: it asks the server in the same container for /api/ready and exits 0
// when it answers 200, 1 otherwise. The runtime image has no shell and no curl (DEP-003), so a
// compose healthcheck runs the binary itself (deploy/compose).
func probe() int {
	var listenAddress string
	if err := config.LoadConfig([]config.Value{
		config.String("LISTEN_ADDRESS").Default(":8080").Into(&listenAddress),
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	url, err := readinessURL(listenAddress)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		fmt.Fprintln(os.Stderr, "not ready:", response.Status)
		return 1
	}
	return 0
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
