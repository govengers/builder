package docker_test

import (
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/client/docker"
)

// engineAt serves handler as the runtime's Engine API on a unix socket and answers its path and
// the paths it was asked.
func engineAt(t *testing.T, handler http.HandlerFunc) (string, func() []string) {
	t.Helper()
	directory, err := os.MkdirTemp("", "engine") // a socket's path has at most about 100 bytes
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	socket := filepath.Join(directory, "docker.sock")
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	require.NoError(t, err)
	var mutex sync.Mutex
	var asked []string
	server := &http.Server{Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		mutex.Lock()
		asked = append(asked, request.URL.Path)
		mutex.Unlock()
		handler(writer, request)
	}), ReadHeaderTimeout: 5e9}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return socket, func() []string {
		mutex.Lock()
		defer mutex.Unlock()
		return append([]string(nil), asked...)
	}
}

func sandboxesWithEngine(t *testing.T, runtime *fakeRuntime, socket string) *docker.Sandboxes {
	t.Helper()
	sandboxes, err := docker.New(&docker.Options{Runner: runtime, Program: "docker", Socket: socket, Instance: "test", CPUs: 2, MemoryBytes: 1 << 30, Processes: 512})
	require.NoError(t, err)
	return sandboxes
}

// With the Engine API's socket the image's digest of an answer lookup is one request there, no
// process of the command line (B74, B99): held, not held, and a reference with a registry, a path
// and a tag as it is.
func TestTheImageDigestIsAskedOfTheEngineAPI(t *testing.T) {
	t.Parallel()
	socket, asked := engineAt(t, func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/images/registry.example.com/team/sandbox:1/json" {
			_, _ = writer.Write([]byte(`{"Id":"sha256:engine","RepoTags":["registry.example.com/team/sandbox:1"]}`))
			return
		}
		writer.WriteHeader(http.StatusNotFound)
		_, _ = writer.Write([]byte(`{"message":"No such image: example.com/missing:1"}`))
	})
	runtime := newFakeRuntime()
	sandboxes := sandboxesWithEngine(t, runtime, socket)

	digest, held, err := sandboxes.LocalImageDigest(t.Context(), "registry.example.com/team/sandbox:1")
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, "sha256:engine", digest)
	_, held, err = sandboxes.LocalImageDigest(t.Context(), "example.com/missing:1")
	require.NoError(t, err)
	require.False(t, held, "the engine's 404 is an image the runtime does not hold")
	require.Equal(t, []string{"/images/registry.example.com/team/sandbox:1/json", "/images/example.com/missing:1/json"}, asked())
	require.Empty(t, runtime.commandsStartingWith("image"), "no process of the command line")
}

// An Engine API that fails otherwise (an error of its own, a socket nobody listens on) leaves the
// answer to the command line, which answers the same id.
func TestAFailingEngineAPILeavesTheDigestToTheCommandLine(t *testing.T) {
	t.Parallel()
	failing, _ := engineAt(t, func(writer http.ResponseWriter, _ *http.Request) {
		http.Error(writer, "busy", http.StatusInternalServerError)
	})
	for name, socket := range map[string]string{"an error of its own": failing, "nobody listens": filepath.Join(t.TempDir(), "gone.sock")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runtime := newFakeRuntime()
			digest, held, err := sandboxesWithEngine(t, runtime, socket).LocalImageDigest(t.Context(), "example.com/sandbox:1")
			require.NoError(t, err)
			require.True(t, held)
			require.Equal(t, "sha256:feed", digest, "the command line's answer")
			require.Len(t, runtime.commandsStartingWith("image", "inspect"), 1)
		})
	}
}

// The Engine API asks the engine the command line talks to, or none: a configuration it cannot
// follow is refused, never another engine than the one that runs the sandboxes (B74).
func TestTheEngineAPIFollowsTheCommandLinesEngine(t *testing.T) {
	t.Parallel()
	withContext := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(withContext, "config.json"), []byte(`{"currentContext":"remote"}`), 0o600))
	withDefault := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(withDefault, "config.json"), []byte(`{"currentContext":"default","auths":{}}`), 0o600))
	for name, testCase := range map[string]struct {
		environment []string
		socket      string
	}{
		"nothing set":                    {environment: []string{"HOME=" + t.TempDir()}, socket: "/var/run/docker.sock"},
		"DOCKER_HOST a unix socket":      {environment: []string{"DOCKER_HOST=unix:///run/user/1000/docker.sock"}, socket: "/run/user/1000/docker.sock"},
		"the default context":            {environment: []string{"DOCKER_CONTEXT=default", "DOCKER_CONFIG=" + withDefault}, socket: "/var/run/docker.sock"},
		"DOCKER_HOST over a context":     {environment: []string{"DOCKER_HOST=unix:///other.sock", "DOCKER_CONFIG=" + withContext}, socket: "/other.sock"},
		"DOCKER_HOST over TCP":           {environment: []string{"DOCKER_HOST=tcp://engine.example.com:2376"}},
		"DOCKER_HOST over SSH":           {environment: []string{"DOCKER_HOST=ssh://builder@engine.example.com"}},
		"DOCKER_CONTEXT":                 {environment: []string{"DOCKER_CONTEXT=remote"}},
		"a context in the configuration": {environment: []string{"DOCKER_CONFIG=" + withContext}},
		"TLS":                            {environment: []string{"DOCKER_HOST=unix:///var/run/docker.sock", "DOCKER_TLS_VERIFY=1"}},
		"a certificate path":             {environment: []string{"DOCKER_CERT_PATH=/certs"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			socket, err := docker.EngineSocket(testCase.environment)
			if testCase.socket == "" {
				require.ErrorIs(t, err, docker.ErrEngineUnreachable)
				return
			}
			require.NoError(t, err)
			require.Equal(t, testCase.socket, socket)
		})
	}
}

// A 404 is an image the runtime does not hold only by the engine's own "No such image"; any other
// 404 on the socket (a proxy, a route it lacks) leaves the answer to the command line (ERR-005).
func TestOnlyTheEnginesNoSuchImageIsAnImageNotHeld(t *testing.T) {
	t.Parallel()
	socket, _ := engineAt(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusNotFound)
		_, _ = writer.Write([]byte(`{"message":"page not found"}`))
	})
	runtime := newFakeRuntime()
	digest, held, err := sandboxesWithEngine(t, runtime, socket).LocalImageDigest(t.Context(), "example.com/sandbox:1")
	require.NoError(t, err)
	require.True(t, held, "the command line holds it")
	require.Equal(t, "sha256:feed", digest)
	require.Len(t, runtime.commandsStartingWith("image", "inspect"), 1)
}
