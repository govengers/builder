package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/govengers/builder/internal/process"
)

// engine asks the runtime's Engine API on its unix socket (EngineSocket, the one engine every
// command line is pinned to; DOCKER_ENGINE_API turns it on) where one round trip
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

// ErrEngineUnreachable is a runtime configuration the Engine API path cannot ask as the command
// line does: a host that is no unix socket, or TLS.
var ErrEngineUnreachable = errors.New("the Engine API cannot reach the command line's engine")

// EngineSocket answers the one engine the server talks to with the Engine API on, resolved once at
// its start from environment (KEY=value entries, the server's own): DOCKER_HOST's unix:// path,
// else the default socket. A host that is no unix socket or a TLS setting (DOCKER_TLS_VERIFY,
// DOCKER_CERT_PATH, DOCKER_TLS) is ErrEngineUnreachable. Every command line the server then runs
// is pinned to the same socket (Options.Socket), so no context of the command line's, set now or
// later, can send a call elsewhere (B74).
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
	host := variables["DOCKER_HOST"]
	if host == "" {
		return defaultEngineSocket, nil
	}
	socket, unix := strings.CutPrefix(host, "unix://")
	if !unix || socket == "" {
		return "", fmt.Errorf("%w: DOCKER_HOST %s is no unix socket", ErrEngineUnreachable, host)
	}
	return socket, nil
}

// pinnedEnvironment is the server's environment for every command line it runs with the engine
// pinned to socket: DOCKER_HOST names it, and DOCKER_CONTEXT is gone, so the command line follows
// neither a context variable nor its configuration file's current context (DOCKER_HOST overrides
// it), whatever either says now or later.
func pinnedEnvironment(environment []string, socket string) []string {
	pinned := make([]string, 0, len(environment)+1)
	for _, entry := range environment {
		if name, _, _ := strings.Cut(entry, "="); name != "DOCKER_HOST" && name != "DOCKER_CONTEXT" {
			pinned = append(pinned, entry)
		}
	}
	return append(pinned, "DOCKER_HOST=unix://"+socket)
}

// pinnedRunner runs every command line of the Sandboxes in the pinned environment.
type pinnedRunner struct {
	process.Runner
	environment []string
}

func (p pinnedRunner) Run(ctx context.Context, invocation process.Invocation) (process.Result, error) {
	if invocation.Environment == nil {
		invocation.Environment = p.environment
	}
	return p.Runner.Run(ctx, invocation)
}
