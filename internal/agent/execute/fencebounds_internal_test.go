package execute

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/govengers/builder/internal/agent/protocol"
)

// Between the largest fence a leader with standbys names and its grace, the drift of the agent's
// clock, the kill and the network fit (B85): none of the constants moves alone. A slow clock
// stretches the fence by the reciprocal of its rate.
func TestTheFenceMarginHoldsDriftKillAndNetwork(t *testing.T) {
	t.Parallel()
	margin := protocol.FenceMarginSeconds * time.Second
	fence := protocol.MaximumStandbyGraceSeconds*time.Second - margin

	elapsed := fence * 1000 / (1000 - protocol.FenceDriftPerMille)

	assert.LessOrEqual(t, elapsed+killBound+protocol.FenceNetworkSeconds*time.Second, fence+margin)
}
