package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// readiness serves /api/ready with handler on a loopback port and points LISTEN_ADDRESS at it,
// the environment `server probe` reads.
func readiness(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ready", handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	t.Setenv("LISTEN_ADDRESS", server.Listener.Addr().String())
}

func runProbe(t *testing.T, timeout time.Duration) (int, string) {
	t.Helper()
	var output strings.Builder
	code := probe(&output, timeout)
	return code, output.String()
}

func TestTheProbeExitsZeroWhenTheServerIsReady(t *testing.T) {
	readiness(t, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusOK) })
	code, output := runProbe(t, time.Second)
	require.Equal(t, 0, code)
	require.Empty(t, output)
}

func TestTheProbeExitsOneWhenTheServerIsNotReady(t *testing.T) {
	readiness(t, func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusServiceUnavailable)
	})
	code, output := runProbe(t, time.Second)
	require.Equal(t, 1, code)
	require.Contains(t, output, "503 Service Unavailable")
}

func TestTheProbeExitsOneWhenNothingListens(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	t.Setenv("LISTEN_ADDRESS", address)
	code, output := runProbe(t, time.Second)
	require.Equal(t, 1, code)
	require.Contains(t, output, "connection refused")
}

func TestTheProbeExitsOneWhenTheServerAnswersTooLate(t *testing.T) {
	release := make(chan struct{})
	readiness(t, func(writer http.ResponseWriter, _ *http.Request) {
		<-release
		writer.WriteHeader(http.StatusOK)
	})
	t.Cleanup(func() { close(release) }) // before the server's Close, which waits for the handler
	start := time.Now()
	code, output := runProbe(t, 50*time.Millisecond)
	require.Equal(t, 1, code)
	require.Contains(t, output, "context deadline exceeded")
	require.Less(t, time.Since(start), time.Second, "the timeout bounds the probe")
}

func TestTheProbeExitsOneOnAnInvalidListenAddress(t *testing.T) {
	t.Setenv("LISTEN_ADDRESS", "8080")
	code, output := runProbe(t, time.Second)
	require.Equal(t, 1, code)
	require.Contains(t, output, `LISTEN_ADDRESS "8080"`)
}

func TestTheReadinessURLIsOnLoopbackForEveryInterface(t *testing.T) {
	t.Parallel()
	for listenAddress, want := range map[string]string{
		":8080":          "http://127.0.0.1:8080/api/ready",
		"0.0.0.0:8080":   "http://127.0.0.1:8080/api/ready",
		"[::]:8080":      "http://127.0.0.1:8080/api/ready",
		"[::1]:8080":     "http://[::1]:8080/api/ready",
		"10.0.0.7:8080":  "http://10.0.0.7:8080/api/ready",
		"localhost:9000": "http://localhost:9000/api/ready",
	} {
		url, err := readinessURL(listenAddress)
		require.NoError(t, err, listenAddress)
		require.Equal(t, want, url, listenAddress)
	}
}
