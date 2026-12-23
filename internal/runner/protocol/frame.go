// Package protocol is the frame protocol between the agent and the runner, PID 1 of every sandbox
// (design B87). One unix socket carries frames in both directions: one byte type, four bytes
// big-endian length, then the payload. The payload of `output` is the command's raw bytes, that of
// `release` is empty, every other payload is one JSON object. Version 1 is described in
// docs/design.md B87, version 2 adds the job's `directory` (B130), version 3 the `evidence` of
// `exited` (B148), version 4 its `load` (B133); a change of a frame's meaning raises Version. The runner is the agent's own
// binary, mounted into the sandbox, so both sides always speak the same version; an agent refuses
// a `hello` of any other.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Version is the protocol's version; the runner sends it in `hello`.
const Version = 4

// MaximumPayload bounds every frame's payload (B87: at most 1 MiB), so a reader never holds more
// than one such buffer per frame, whatever its peer announces.
const MaximumPayload = 1 << 20

const headerLength = 5

// Type is a frame's first byte. Runner-to-agent types are below 0x80, agent-to-runner types above.
type Type byte

const (
	TypeHello   Type = 0x01
	TypeStarted Type = 0x02
	TypeFailed  Type = 0x03
	TypeOutput  Type = 0x04
	TypeExited  Type = 0x05
	TypeEcho    Type = 0x06
	TypeJob     Type = 0x81
	TypeStop    Type = 0x82
	TypeRelease Type = 0x83
	TypeProbe   Type = 0x84
)

// String names the type as B87 does.
func (t Type) String() string {
	switch t {
	case TypeHello:
		return "hello"
	case TypeStarted:
		return "started"
	case TypeFailed:
		return "failed"
	case TypeOutput:
		return "output"
	case TypeExited:
		return "exited"
	case TypeEcho:
		return "echo"
	case TypeJob:
		return "job"
	case TypeStop:
		return "stop"
	case TypeRelease:
		return "release"
	case TypeProbe:
		return "probe"
	default:
		return fmt.Sprintf("unknown type 0x%02x", byte(t))
	}
}

// Frame is one frame as it travels: its type and its undecoded payload.
type Frame struct {
	Type    Type
	Payload []byte
}

var (
	// ErrTooLarge is a frame whose announced payload exceeds MaximumPayload.
	ErrTooLarge = errors.New("frame payload over 1 MiB")
	// ErrBroken is a frame that breaks the protocol: an unknown type, a type the sender may not
	// send, or a payload that is not the type's form.
	ErrBroken = errors.New("frame breaks the protocol")
)

// WriteFrame writes one frame in one call to writer, so frames of concurrent writers that share a
// lock never interleave within a frame.
func WriteFrame(writer io.Writer, frame Frame) error {
	if len(frame.Payload) > MaximumPayload {
		return fmt.Errorf("write %s: %w", frame.Type, ErrTooLarge)
	}
	buffer := make([]byte, headerLength+len(frame.Payload))
	buffer[0] = byte(frame.Type)
	binary.BigEndian.PutUint32(buffer[1:headerLength], uint32(len(frame.Payload))) //nolint:gosec // G115: bounded by MaximumPayload above
	copy(buffer[headerLength:], frame.Payload)
	if _, err := writer.Write(buffer); err != nil {
		return fmt.Errorf("write %s: %w", frame.Type, err)
	}
	return nil
}

// ReadFrame reads one frame. It allocates the payload only after the length passed the bound, so a
// peer cannot make it reserve more than MaximumPayload. io.EOF means the peer closed between
// frames; a frame cut short is io.ErrUnexpectedEOF.
func ReadFrame(reader io.Reader) (Frame, error) {
	var header [headerLength]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return Frame{}, err // unwrapped: a clean close stays io.EOF for the caller
	}
	length := binary.BigEndian.Uint32(header[1:])
	if length > MaximumPayload {
		return Frame{}, fmt.Errorf("read %s of %d bytes: %w", Type(header[0]), length, ErrTooLarge)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return Frame{}, fmt.Errorf("read %s: %w", Type(header[0]), noEOF(err))
	}
	return Frame{Type: Type(header[0]), Payload: payload}, nil
}

// noEOF turns an end inside a frame into io.ErrUnexpectedEOF: only an end between frames is a clean close.
func noEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
