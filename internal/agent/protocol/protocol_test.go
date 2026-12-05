package protocol_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// An accepted or started frame without its time is malformed (1007): it would record its
// delivery at the zero time and a launch of 0 s.
func TestARunEventWithoutItsTimeIsMalformed(t *testing.T) {
	t.Parallel()
	for _, frameType := range []string{protocol.TypeAccepted, protocol.TypeStarted} {
		event := protocol.RunEvent{Type: frameType, Run: uuid.New(), Fence: 1, At: time.Now()}
		data, err := json.Marshal(event)
		require.NoError(t, err)
		require.NoError(t, protocol.Decode(data, &protocol.RunEvent{}), frameType)

		event.At = time.Time{}
		data, err = json.Marshal(event)
		require.NoError(t, err)
		require.ErrorIs(t, protocol.Decode(data, &protocol.RunEvent{}), protocol.ErrMalformed, frameType)

		without := []byte(`{"type":"` + frameType + `","run":"` + uuid.NewString() + `","fence":1}`)
		require.ErrorIs(t, protocol.Decode(without, &protocol.RunEvent{}), protocol.ErrMalformed, frameType)
	}
}
