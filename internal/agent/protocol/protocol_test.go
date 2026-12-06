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
func TestAnAssignmentEventWithoutItsTimeIsMalformed(t *testing.T) {
	t.Parallel()
	for _, frameType := range []string{protocol.TypeAccepted, protocol.TypeStarted} {
		event := protocol.AssignmentEvent{Type: frameType, Assignment: uuid.New(), Fence: 1, At: time.Now()}
		data, err := json.Marshal(event)
		require.NoError(t, err)
		require.NoError(t, protocol.Decode(data, &protocol.AssignmentEvent{}), frameType)

		event.At = time.Time{}
		data, err = json.Marshal(event)
		require.NoError(t, err)
		require.ErrorIs(t, protocol.Decode(data, &protocol.AssignmentEvent{}), protocol.ErrMalformed, frameType)

		without := []byte(`{"type":"` + frameType + `","assignment":"` + uuid.NewString() + `","fence":1}`)
		require.ErrorIs(t, protocol.Decode(without, &protocol.AssignmentEvent{}), protocol.ErrMalformed, frameType)
	}
}

// A hello names the agent's architecture, amd64 with its GOAMD64 or arm64 with its GOARM64; any
// other, or a level Go does not accept, is malformed (B130).
func TestAHelloNamesAnArchitectureGoAccepts(t *testing.T) {
	t.Parallel()
	for architecture, valid := range map[protocol.Architecture]bool{
		{GoArch: "amd64", GoAMD64: "v1"}:                  true,
		{GoArch: "amd64", GoAMD64: "v4"}:                  true,
		{GoArch: "arm64", GoARM64: "v8.0"}:                true,
		{GoArch: "arm64", GoARM64: "v9.5,lse,crypto"}:     true,
		{GoArch: "amd64"}:                                 false,
		{GoArch: "amd64", GoAMD64: "v5"}:                  false,
		{GoArch: "amd64", GoAMD64: "v1", GoARM64: "v8.0"}: false,
		{GoArch: "arm64", GoARM64: "v9.6"}:                false,
		{GoArch: "arm64", GoARM64: "v8.0,sve"}:            false,
		{GoArch: "arm64", GoAMD64: "v1"}:                  false,
		{GoArch: "arm64", GoARM64: "v8.0", GoAMD64: "v1"}: false,
		{GoArch: "riscv64"}:                               false,
		{}:                                                false,
	} {
		hello := protocol.Hello{
			Type: protocol.TypeHello, Session: uuid.New(), Version: "1", Architecture: architecture,
			Limits: protocol.Limits{CPUs: 1, Memory: 1, Processes: 1},
		}
		data, err := json.Marshal(hello)
		require.NoError(t, err)
		if valid {
			require.NoError(t, protocol.Decode(data, &protocol.Hello{}), "%+v", architecture)
		} else {
			require.ErrorIs(t, protocol.Decode(data, &protocol.Hello{}), protocol.ErrMalformed, "%+v", architecture)
		}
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
