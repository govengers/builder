package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

// engine asks the runtime's Engine API on its unix socket (EngineSocket: the engine the command
// line talks to; DOCKER_ENGINE_API turns it on) where one round trip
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
		// Absent only by the engine's own word, as the command line's "No such image" (ERR-005): a
		// 404 of something else on the socket (a proxy, a route it lacks) is a failure.
		var refusal struct {
			Message string `json:"message"`
		}
		if json.NewDecoder(body).Decode(&refusal) == nil && strings.HasPrefix(refusal.Message, "No such image") {
			return "", fmt.Errorf("inspect image %s: %w", name, errNoSuchObject)
		}
		return "", fmt.Errorf("inspect image %s: the engine answered %s: %s", name, response.Status, refusal.Message)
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

// defaultEngineSocket is where the command line finds the engine when nothing names another.
const defaultEngineSocket = "/var/run/docker.sock"

// ErrEngineUnreachable is a runtime configuration the Engine API path cannot follow as the
// command line does: asking another engine than the one that runs the sandboxes would let an
// answer lookup read one image's digest while the execution runs another (B74).
var ErrEngineUnreachable = errors.New("the Engine API cannot follow the command line's runtime configuration")

// EngineSocket answers the unix socket of the engine the command line talks to in environment
// (KEY=value entries, the server's own), resolved as `docker` resolves it: DOCKER_HOST's unix://
// path, else the default socket. A context (DOCKER_CONTEXT, or the current context of the command
// line's configuration file), TLS (DOCKER_TLS_VERIFY, DOCKER_CERT_PATH, DOCKER_TLS) or a host that
// is no unix socket is ErrEngineUnreachable.
func EngineSocket(environment []string) (string, error) {
	variables := map[string]string{}
	for _, entry := range environment {
		if name, value, found := strings.Cut(entry, "="); found {
			variables[name] = value
		}
	}
	for _, tls := range []string{"DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH", "DOCKER_TLS"} {
		if variables[tls] != "" {
			return "", fmt.Errorf("%w: %s is set", ErrEngineUnreachable, tls)
		}
	}
	if context := variables["DOCKER_CONTEXT"]; context != "" && context != "default" {
		return "", fmt.Errorf("%w: DOCKER_CONTEXT names the context %s", ErrEngineUnreachable, context)
	}
	if host := variables["DOCKER_HOST"]; host != "" {
		socket, unix := strings.CutPrefix(host, "unix://")
		if !unix || socket == "" {
			return "", fmt.Errorf("%w: DOCKER_HOST %s is no unix socket", ErrEngineUnreachable, host)
		}
		return socket, nil
	}
	context, err := currentContext(variables)
	if err != nil {
		return "", err
	}
	if context != "" && context != "default" {
		return "", fmt.Errorf("%w: the command line's configuration names the current context %s", ErrEngineUnreachable, context)
	}
	return defaultEngineSocket, nil
}

// currentContext is the context the command line's configuration file names (its directory is
// DOCKER_CONFIG, else ~/.docker); none without the file.
func currentContext(variables map[string]string) (string, error) {
	directory := variables["DOCKER_CONFIG"]
	if directory == "" {
		if variables["HOME"] == "" {
			return "", nil
		}
		directory = filepath.Join(variables["HOME"], ".docker")
	}
	encoded, err := os.ReadFile(filepath.Join(directory, "config.json")) //nolint:gosec // G304: the command line's own configuration
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the command line's configuration: %w", err)
	}
	var configuration struct {
		CurrentContext string `json:"currentContext"`
	}
	if err := json.Unmarshal(encoded, &configuration); err != nil {
		return "", fmt.Errorf("read the command line's configuration: %w", err)
	}
	return configuration.CurrentContext, nil
}
