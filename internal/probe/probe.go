// Package probe asks a builder process in the same container whether it is ready: the runtime
// image has no shell and no curl (DEP-003), so a compose healthcheck runs the binary itself.
package probe

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"
)

// Ready fails unless GET path on the listener behind address answers 200 within timeout (URL).
func Ready(setting, address, path string, timeout time.Duration) error {
	url, err := URL(setting, address, path)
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
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s answered %s", url, response.Status)
	}
	return nil
}

// URL is path on the listener behind address, on loopback for a listener on every interface.
// setting names the address's setting in the error of an address that is none.
func URL(setting, address, path string) (string, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return "", fmt.Errorf("%s %q: %w", setting, address, err)
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, port) + path, nil
}
