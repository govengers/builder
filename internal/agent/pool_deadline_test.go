package agent

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// A pass over the targets ends at its own bound however many lookups hang: the rest are reported
// without a digest.
func TestAHangingRuntimeDelaysAPoolReportByOnePassBoundOnly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		hanging := func(ctx context.Context, _ string) (string, error) {
			<-ctx.Done()
			return "", ctx.Err()
		}
		pool := newPool(hanging, wideevent.EmitterFunc(func(*wideevent.Event) {}), time.Hour)
		targets := []protocol.PoolTarget{}
		for index := range 64 {
			targets = append(targets, protocol.PoolTarget{Project: uuid.New(), Image: "example.com/image:" + strconv.Itoa(index)})
		}
		began := time.Now()

		frame, _, failed := pool.read(t.Context(), 1, targets)

		require.Equal(t, poolPassBound, time.Since(began))
		require.Len(t, failed, 64)
		require.Len(t, frame.Projects, 64)
		require.Empty(t, frame.Projects[63].Digests)
	})
}
