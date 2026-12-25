package execute

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// What the first execution left of the limit is the second's, below a second too; nothing left is
// no second execution (B120).
func TestTheSecondExecutionHasWhatTheFirstLeftBelowASecondToo(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		job := Assignment{Timeout: 3 * time.Second, Again: &Again{Command: []string{"just", "check"}}}
		first := Result{startedSeen: time.Now()}
		time.Sleep(2500 * time.Millisecond) //nolint:forbidigo // the bubble's clock

		second, left := secondTry(job, first)

		require.True(t, left)
		require.Equal(t, 500*time.Millisecond, second.budget)

		time.Sleep(500 * time.Millisecond) //nolint:forbidigo // the bubble's clock
		_, left = secondTry(job, first)
		require.False(t, left)
	})
}
