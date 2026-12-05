package probe_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/probe"
)

func TestTheURLIsOnLoopbackForEveryInterface(t *testing.T) {
	t.Parallel()
	for address, want := range map[string]string{ // listen address: readiness URL
		":8080":                "http://127.0.0.1:8080/ready",
		"0.0.0.0:8080":         "http://127.0.0.1:8080/ready",
		"[::]:8080":            "http://127.0.0.1:8080/ready",
		"[::1]:8080":           "http://[::1]:8080/ready",
		"192.0.2.7:8080":       "http://192.0.2.7:8080/ready",
		"api.example.com:9000": "http://api.example.com:9000/ready",
	} {
		url, err := probe.URL("LISTEN_ADDRESS", address, "/ready")
		require.NoError(t, err, address)
		require.Equal(t, want, url, address)
	}
	_, err := probe.URL("METRICS_ADDRESS", "9091", "/ready")
	require.ErrorContains(t, err, `METRICS_ADDRESS "9091"`)
}
