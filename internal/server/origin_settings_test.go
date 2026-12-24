package server_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/server"
)

func TestOnlyABareWebOriginIsTrusted(t *testing.T) {
	t.Parallel()
	require.NoError(t, server.CheckTrustedOrigins(nil))
	require.NoError(t, server.CheckTrustedOrigins([]string{"https://example.com", "http://[::1]:8080"}))
	for _, origin := range []string{"", "https://", "https://example.com?x", "https://example.com#x", "ws://example.com", "https://%zz"} {
		require.ErrorContains(t, server.CheckTrustedOrigins([]string{"https://example.com", origin}), "ALLOWED_ORIGINS", origin)
	}
}

// What a refused entry holds is never said: origins with a password or a token in them are what
// gets refused.
func TestARefusedOriginIsNamedByItsPositionAlone(t *testing.T) {
	t.Parallel()
	for _, origin := range []string{
		"https://name:secret-marker@example.com", "https://example.com/?token=secret-marker",
		"https://name:secret-marker%zz@example.com", "secret-marker", "https://secret-marker host",
	} {
		err := server.CheckTrustedOrigins([]string{"https://example.com", origin})

		require.ErrorContains(t, err, "entry 2 ", origin)
		require.NotContains(t, err.Error(), "secret-marker", origin)
	}
}
