package controller

import (
	"bytes"
	"fmt"
	"io"
	"strconv"
)

// heldReport is the answer of a push with receive-pack's report held back until the push is taken
// (B167): the report comes on the side band's first channel, everything else, the keepalives and
// the hook's messages, goes out at once. A push that is not taken then says why on the side
// band's error channel, where git ends the push with that sentence.
type heldReport struct {
	to      io.Writer
	pending []byte
	held    bytes.Buffer
	// banded says whether the report comes on a side band; without one it goes out as it comes.
	banded bool
}

const (
	packetLength = 4
	reportBand   = 1
	errorBand    = 3
)

// Write passes on the packets of data that are no part of the report.
func (h *heldReport) Write(data []byte) (int, error) {
	h.pending = append(h.pending, data...)
	for len(h.pending) >= packetLength {
		length64, err := strconv.ParseUint(string(h.pending[:packetLength]), 16, 16)
		length := max(int(length64), packetLength) // a flush, "0000", is its own four bytes
		if err != nil {
			length = len(h.pending) // no packets: nothing to hold
		}
		if len(h.pending) < length {
			break
		}
		packet := h.pending[:length]
		// A packet of the report: on its band with more than the band's byte, which a keepalive
		// has alone, and the flush that ends it.
		report := err == nil && (length > packetLength+1 && packet[packetLength] == reportBand || h.banded && length64 == 0)
		if report {
			h.banded = true
			h.held.Write(packet)
		} else if _, writeError := h.to.Write(packet); writeError != nil {
			return 0, writeError
		}
		h.pending = h.pending[length:]
	}
	return len(data), nil
}

// release lets the report go: the push is taken.
func (h *heldReport) release() error {
	_, err := h.to.Write(append(h.held.Bytes(), h.pending...))
	return err
}

// refuse says sentence instead of the report; false where there is no side band to say it on.
func (h *heldReport) refuse(sentence string) bool {
	if !h.banded {
		return false
	}
	message := string(rune(errorBand)) + sentence + "\n"
	_, err := fmt.Fprintf(h.to, "%04x%s", packetLength+len(message), message)
	return err == nil
}
