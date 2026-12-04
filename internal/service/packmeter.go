package service

import (
	"bytes"
	"encoding/binary"
	"io"
)

// flushPacket is git's flush-pkt: a request that holds only it carries no command.
const flushPacket = "0000"

// packSignature heads a pack: "PACK", a version (2 or 3) and the count of its objects, each four
// bytes big-endian (git's gitformat-pack).
var packSignature = []byte("PACK")

const packHeaderLength = 12

// packMeter counts the bytes of a push's request as receive-pack reads them, and reads the object
// count from the header of the pack that follows the commands (B8): the first "PACK" followed by
// version 2 or 3. The commands are pkt-lines of hex ids and ref names, which never hold that
// signature with a binary version after it. No byte is read twice and nothing but the header is
// parsed.
type packMeter struct {
	reader io.Reader
	count  int64
	// carry is the end of what was read so far, as long as a header split across two reads needs.
	carry         []byte
	objectsInPack *int64
}

func (m *packMeter) Read(data []byte) (int, error) {
	read, err := m.reader.Read(data)
	m.count += int64(read)
	if read > 0 && m.objectsInPack == nil {
		m.scan(data[:read])
	}
	return read, err
}

func (m *packMeter) scan(data []byte) {
	window := append(m.carry, data...) //nolint:gocritic // a new slice of carry and data is the point
	for {
		start := bytes.Index(window, packSignature)
		if start < 0 {
			m.carry = keepTail(window, len(packSignature)-1)
			return
		}
		if len(window)-start < packHeaderLength {
			m.carry = bytes.Clone(window[start:])
			return
		}
		header := window[start : start+packHeaderLength]
		if version := binary.BigEndian.Uint32(header[4:8]); version == 2 || version == 3 {
			m.objectsInPack, m.carry = new(int64(binary.BigEndian.Uint32(header[8:12]))), nil
			return
		}
		window = window[start+1:]
	}
}

// objects is the pack's object count, nil without a pack (a probe, a refused request).
func (m *packMeter) objects() *int64 { return m.objectsInPack }

func keepTail(window []byte, length int) []byte {
	if len(window) <= length {
		return bytes.Clone(window)
	}
	return bytes.Clone(window[len(window)-length:])
}
