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

// configure sets every input of the server's configuration (CFG-005), as in its container, with
// LISTEN_ADDRESS at listenAddress: nothing comes from the shell that runs the tests.
func configure(t *testing.T, listenAddress string) {
	t.Helper()
	for name, value := range map[string]string{
		"DATABASE_URL":                 "postgres://builder@db.example.com/builder",
		"DATABASE_MAXIMUM_CONNECTIONS": "20",
		"LISTEN_ADDRESS":               listenAddress,
		"METRICS_ADDRESS":              ":9090",
		"BOOTSTRAP_ADMIN_KEY":          "",
		"ALLOWED_ORIGINS":              "",
		"DEVELOPMENT_LOGS":             "false",
		"READINESS_DELAY_SECONDS":      "5",
	} {
		t.Setenv(name, value)
	}
}

// readiness serves /api/ready with handler on a loopback port and points LISTEN_ADDRESS at it.
func readiness(t *testing.T, handler http.HandlerFunc) {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ready", handler)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	configure(t, server.Listener.Addr().String())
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
	configure(t, address)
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
	configure(t, "8080")
	code, output := runProbe(t, time.Second)
	require.Equal(t, 1, code)
	require.Contains(t, output, `LISTEN_ADDRESS "8080"`)
}

func TestTheProbeExitsOneOnTheServersInvalidConfiguration(t *testing.T) {
	readiness(t, func(writer http.ResponseWriter, _ *http.Request) { writer.WriteHeader(http.StatusOK) })
	t.Setenv("DATABASE_URL", "")
	code, output := runProbe(t, time.Second)
	require.Equal(t, 1, code, "the probe reads the server's one configuration, so a server that cannot start is not healthy")
	require.Contains(t, output, "DATABASE_URL")
}

func TestOnlyNoArgumentOrProbeIsAValidCommandLine(t *testing.T) {
	t.Parallel()
	for _, valid := range []struct {
		arguments []string
		probing   bool
	}{{nil, false}, {[]string{"probe"}, true}} {
		probing, err := parseArguments(valid.arguments)
		require.NoError(t, err, valid.arguments)
		require.Equal(t, valid.probing, probing, valid.arguments)
	}
	for _, invalid := range [][]string{{"probe", "x"}, {"serve"}, {"--probe"}, {""}} {
		_, err := parseArguments(invalid)
		require.EqualError(t, err, usage, invalid)
	}
}

func TestTheReadinessURLIsOnLoopbackForEveryInterface(t *testing.T) {
	t.Parallel()
	for listenAddress, want := range map[string]string{ // listen address: readiness URL
		":8080":                "http://127.0.0.1:8080/api/ready",
		"0.0.0.0:8080":         "http://127.0.0.1:8080/api/ready",
		"[::]:8080":            "http://127.0.0.1:8080/api/ready",
		"[::1]:8080":           "http://[::1]:8080/api/ready",
		"192.0.2.7:8080":       "http://192.0.2.7:8080/api/ready",
		"api.example.com:9000": "http://api.example.com:9000/api/ready",
	} {
		url, err := readinessURL(listenAddress)
		require.NoError(t, err, listenAddress)
		require.Equal(t, want, url, listenAddress)
	}
}

func TestLimitExecFailsOnABadCommandLine(t *testing.T) {
	t.Parallel()
	var stderr strings.Builder
	require.Equal(t, 2, limitExec(&stderr, []string{"1"}))
	require.Contains(t, stderr.String(), "usage")
}
