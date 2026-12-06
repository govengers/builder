package service

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The keep gets a tenth of its recovery window, but at least keepFloor, and never more than half
// the window, which stays the count's (B92).
func TestTheKeepReserveIsATenthButAtLeastTheFloor(t *testing.T) {
	t.Parallel()
	require.Equal(t, 6*time.Second, defaultKeepReserve(defaultRecoveryTimeout), "the default window: the floor, not 3 s")
	require.GreaterOrEqual(t, defaultRecoveryTimeout-defaultKeepReserve(defaultRecoveryTimeout), defaultCountTimeout+4*time.Second,
		"a count that fits its own timeout is never cut for the keep (review of PR #30)")
	require.Equal(t, 20*time.Second, defaultKeepReserve(200*time.Second), "a long window: its tenth")
	require.Equal(t, 5*time.Second, defaultKeepReserve(10*time.Second), "a short window: half of it")
	require.Equal(t, 500*time.Millisecond, defaultKeepReserve(time.Second))
}
