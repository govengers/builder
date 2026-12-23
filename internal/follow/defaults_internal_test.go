package follow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A dead or frozen server is noticed within 15 s and a new one dialed within 5 s more (B72).
func TestAFollowersDefaultsNoticeADeadServer(t *testing.T) {
	follower, err := New(&Options{ServerURL: "https://example.com", APIKey: "key"})

	require.NoError(t, err)
	require.Equal(t, 15*time.Second, follower.options.IdleTimeout)
	require.Equal(t, 5*time.Second, follower.dialer.HandshakeTimeout)
}
