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

// A welcome names the workspace bounds (B82); one of an older leader names none and is taken, its
// runs refused at their checkout. Bounds that are not positive are malformed.
func TestAWelcomesWorkspaceBoundsArePositiveOrMissing(t *testing.T) {
	t.Parallel()
	welcome := protocol.Welcome{
		Type: protocol.TypeWelcome, Generation: 1, Assignments: []protocol.Assign{}, PoolTargets: []json.RawMessage{},
		WorkspaceBounds: &protocol.WorkspaceBounds{MaximumFiles: 2, MaximumBytes: 3},
	}
	data, err := json.Marshal(welcome)
	require.NoError(t, err)
	var decoded protocol.Welcome
	require.NoError(t, protocol.Decode(data, &decoded))
	require.Equal(t, welcome.WorkspaceBounds, decoded.WorkspaceBounds)

	older := []byte(`{"type":"welcome","epoch":1,"generation":1,"graceSeconds":75,"assignments":[],"poolTargets":[]}`)
	decoded = protocol.Welcome{}
	require.NoError(t, protocol.Decode(older, &decoded), "an older leader's welcome")
	require.Nil(t, decoded.WorkspaceBounds)

	for _, bounds := range []protocol.WorkspaceBounds{{MaximumBytes: 3}, {MaximumFiles: 2}, {}, {MaximumFiles: -1, MaximumBytes: 3}} {
		welcome.WorkspaceBounds = &bounds
		data, err := json.Marshal(welcome)
		require.NoError(t, err)
		require.ErrorIs(t, protocol.Decode(data, &protocol.Welcome{}), protocol.ErrMalformed, bounds)
	}
}
