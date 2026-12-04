package protocol_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// A log frame is 16 bytes run, 8 bytes fence, 8 bytes offset, the bytes (B89); one shorter than
// its header, or without a run or a fence, is malformed.
func TestALogFrameRoundTripsAndAShortOneIsMalformed(t *testing.T) {
	t.Parallel()
	sent := protocol.LogBytes{Run: uuid.New(), Fence: 3, Offset: 1 << 40, Data: []byte("bytes")}
	got, err := protocol.DecodeLog(protocol.EncodeLog(sent))
	require.NoError(t, err)
	require.Equal(t, sent, got)

	_, err = protocol.DecodeLog(make([]byte, protocol.LogHeader-1))
	require.ErrorIs(t, err, protocol.ErrMalformed)
	_, err = protocol.DecodeLog(protocol.EncodeLog(protocol.LogBytes{Run: uuid.New()}))
	require.ErrorIs(t, err, protocol.ErrMalformed, "no fence")
}
