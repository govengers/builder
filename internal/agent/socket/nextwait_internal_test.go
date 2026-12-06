package socket

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// The wait before the next dial, without a clock (B82): the backoff with its jitter, never past
// BackoffCap; while the agent holds a run and a leader's return can heal the loss, never past
// HoldingCap, whatever the backoff reached; a refused key (4401), another version (4409) and a
// replaced connection (4000) are never capped by HoldingCap, holding or not.
func TestTheWaitBeforeTheNextDialKeepsItsCaps(t *testing.T) {
	t.Parallel()
	rhythm := Rhythm{BackoffCap: 2 * time.Second, HoldingCap: 100 * time.Millisecond}
	for _, wait := range []time.Duration{0, 50 * time.Millisecond, 99 * time.Millisecond, 100 * time.Millisecond, 800 * time.Millisecond, time.Second, 10 * time.Second} {
		for _, jitter := range []time.Duration{0, wait / 5} {
			backoff := min(wait+jitter, rhythm.BackoffCap)
			require.Equal(t, backoff, rhythm.nextWait(wait, jitter, true, false), "not holding: the backoff, %v + %v", wait, jitter)
			require.Equal(t, min(backoff, rhythm.HoldingCap), rhythm.nextWait(wait, jitter, true, true), "holding, healable: the holding cap, %v + %v", wait, jitter)
			for _, code := range []int{protocol.CloseUnauthorized, protocol.CloseVersion, protocol.CloseReplaced} {
				require.False(t, healable(code), code)
				require.Equal(t, backoff, rhythm.nextWait(wait, jitter, healable(code), true), "code %d: never the holding cap, %v + %v", code, wait, jitter)
			}
			require.True(t, healable(protocol.CloseNotLeader), "a standby's refusal heals with a leader's return")
		}
	}
}
