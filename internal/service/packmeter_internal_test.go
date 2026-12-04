package service

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

// pushRequest is a receive-pack request: one command, a flush and a pack of that many objects.
func pushRequest(objects uint32) []byte {
	request := []byte("00a00000000000000000000000000000000000000000 1111111111111111111111111111111111111111 refs/runs/x\x00report-status\n" + flushPacket)
	header := make([]byte, packHeaderLength)
	copy(header, packSignature)
	binary.BigEndian.PutUint32(header[4:8], 2)
	binary.BigEndian.PutUint32(header[8:12], objects)
	return append(append(request, header...), bytes.Repeat([]byte{0x78}, 100)...)
}

func TestPackMeter(t *testing.T) {
	t.Parallel()
	request := pushRequest(42)
	testCases := []struct {
		name   string
		reader func(io.Reader) io.Reader
	}{
		{name: "in one read", reader: func(reader io.Reader) io.Reader { return reader }},
		{name: "a byte at a time, the header split across reads", reader: iotest.OneByteReader},
		{name: "in halves", reader: iotest.HalfReader},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			meter := &packMeter{reader: testCase.reader(bytes.NewReader(request))}
			read, err := io.ReadAll(meter)
			require.NoError(t, err)
			require.Equal(t, request, read, "every byte passes unchanged")
			require.Equal(t, int64(len(request)), meter.count)
			require.Equal(t, int64(42), *meter.objects())
		})
	}
}

func TestPackMeterWithoutAPack(t *testing.T) {
	t.Parallel()
	for _, request := range [][]byte{[]byte(flushPacket), []byte("0000PACK\x00\x00\x00\x09\x00\x00\x00\x01")} {
		meter := &packMeter{reader: bytes.NewReader(request)}
		_, err := io.ReadAll(meter)
		require.NoError(t, err)
		require.Nil(t, meter.objects(), "a probe has no pack, a version git does not write is none")
	}
}
