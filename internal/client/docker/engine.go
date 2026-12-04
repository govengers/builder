package docker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
)

// engine asks the runtime's Engine API on its unix socket (DOCKER_SOCKET) where one round trip
// replaces a command-line process: the image's digest on a queued run's way to its slot (B74,
// B99), measured at about 60 ms per process of the command line on the deployed host. Every
// other step keeps the command line.
type engine struct {
	client *http.Client
}

// engineAnswerBytes bounds the answer of one inspection; an image's is a few KiB.
const engineAnswerBytes = 4 << 20

// newEngine answers the Engine API on socket, nil for no socket (the command line only).
func newEngine(socket string) *engine {
	if socket == "" {
		return nil
	}
	dialer := &net.Dialer{}
	// A unix socket's dial costs microseconds: each request has its own connection, so nothing
	// of a request outlives it (no idle connection and its goroutines held for the next lookup).
	return &engine{client: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		},
		DisableKeepAlives: true,
	}}}
}

// imageID is the id of the image the runtime holds under name, errNoSuchObject when it holds
// none, as `image inspect` answers it.
func (e *engine) imageID(ctx context.Context, name string) (string, error) {
	// The path keeps the reference as it is (registry/name:tag, @digest): the API routes
	// /images/{name}/json with slashes in name.
	address := url.URL{Scheme: "http", Host: "engine", Path: "/images/" + name + "/json"}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, address.String(), nil)
	if err != nil {
		return "", fmt.Errorf("inspect image %s: %w", name, err)
	}
	response, err := e.client.Do(request)
	if err != nil {
		return "", fmt.Errorf("inspect image %s: %w", name, err)
	}
	defer func() { _ = response.Body.Close() }()
	body := io.LimitReader(response.Body, engineAnswerBytes)
	switch response.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return "", fmt.Errorf("inspect image %s: %w", name, errNoSuchObject)
	default:
		message, _ := io.ReadAll(body)
		return "", fmt.Errorf("inspect image %s: the engine answered %s: %s", name, response.Status, message)
	}
	var inspected struct {
		ID string `json:"Id"`
	}
	if err := json.NewDecoder(body).Decode(&inspected); err != nil {
		return "", fmt.Errorf("inspect image %s: decode: %w", name, err)
	}
	if inspected.ID == "" {
		return "", fmt.Errorf("inspect image %s: an answer without an id: %w", name, errUnexpectedAnswer)
	}
	return inspected.ID, nil
}
