package leadership

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// A server that stops leading says nothing of the standbys, however fresh its last look was.
func TestAServerThatStopsLeadingCountsNoWarmStandbys(t *testing.T) {
	t.Parallel()
	metrics, err := NewMetrics(prometheus.NewRegistry(), "test")
	require.NoError(t, err)
	leader := &Leader{metrics: metrics, state: StateLeading, changed: make(chan struct{})}
	metrics.standbys.set(2, time.Hour)

	leader.becomeLocked(StatePaused)

	require.Zero(t, metrics.standbys.collect())
}
