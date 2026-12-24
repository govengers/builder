package leadership

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// With standbys a resume tries again within Retry, its jitter included (B160).
func TestAResumeWithStandbysWaitsAtMostRetryWithItsJitter(t *testing.T) {
	t.Parallel()
	const retry = 2 * time.Second
	ceiling := resumeCeiling(true, retry)
	for range 1000 {
		require.LessOrEqual(t, resumeDelay(ceiling, 9), retry)
	}
}
