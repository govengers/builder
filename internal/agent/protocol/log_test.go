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

// A hello's holding is decoded entry by entry: a logBytes past int64 either way, or outside a
// log's bound, makes the hello malformed, never an entry quietly left out (B86, B89).
func TestAHelloWithAnOverflowingHeldLengthIsMalformed(t *testing.T) {
	t.Parallel()
	for name, logBytes := range map[string]string{
		"above int64": "9223372036854775808", "below int64": "-9223372036854775809", "negative": "-1", "past the bound": "17000000",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hello := `{"type":"hello","session":"` + uuid.NewString() + `","version":"1","limits":{"cpus":1,"memory":1,"processes":1},` +
				`"capacity":{"runs":1,"free":0},"occupied":[],"abandoned":[],` +
				`"holding":[{"run":"` + uuid.NewString() + `","fence":1,"logBytes":` + logBytes + `}]}`
			var decoded protocol.Hello
			require.ErrorIs(t, protocol.Decode([]byte(hello), &decoded), protocol.ErrMalformed)
		})
	}
}
