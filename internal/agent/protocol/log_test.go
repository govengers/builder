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
	sent := protocol.LogBytes{Assignment: uuid.New(), Fence: 3, Offset: 1 << 40, Data: []byte("bytes")}
	got, err := protocol.DecodeLog(protocol.EncodeLog(sent))
	require.NoError(t, err)
	require.Equal(t, sent, got)

	_, err = protocol.DecodeLog(make([]byte, protocol.LogHeader-1))
	require.ErrorIs(t, err, protocol.ErrMalformed)
	_, err = protocol.DecodeLog(protocol.EncodeLog(protocol.LogBytes{Assignment: uuid.New()}))
	require.ErrorIs(t, err, protocol.ErrMalformed, "no fence")
}

// A hello's holding is decoded entry by entry: a logBytes past int64 either way, or outside a
// log's bound, makes the hello malformed, never an entry quietly left out (B86, B89).
func TestAHelloWithAnOverflowingHeldLengthIsMalformed(t *testing.T) {
	t.Parallel()
	hello := func(logBytes string) []byte {
		return []byte(`{"type":"hello","session":"` + uuid.NewString() + `","version":"1","goarch":"amd64","goamd64":"v1",` +
			`"limits":{"cpus":1,"memory":1,"processes":1},"capacity":{"runs":1,"free":0},"occupied":[],"abandoned":[],` +
			`"holding":[{"assignment":"` + uuid.NewString() + `","fence":1,"logBytes":` + logBytes + `}]}`)
	}
	require.NoError(t, protocol.Decode(hello("1"), &protocol.Hello{}), "the same hello with a length in its bound")
	for name, logBytes := range map[string]string{
		"above int64": "9223372036854775808", "below int64": "-9223372036854775809", "negative": "-1", "past the bound": "17000000",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, protocol.Decode(hello(logBytes), &protocol.Hello{}), protocol.ErrMalformed)
		})
	}
}
