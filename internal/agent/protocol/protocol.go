// Package protocol is the agent socket's wire format (design B82): the subprotocol, the close
// codes and the text frames, one JSON object each with a type. The server's hub and the agent
// (W8e) share it. Binary frames carry log bytes (B89).
package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Subprotocol is the WebSocket subprotocol of version 1; another version is refused with
// CloseVersion.
const Subprotocol = "builder-agent.1"

// The close codes of the agent socket (B82); a malformed frame closes with 1007
// (websocket.CloseInvalidFramePayloadData).
const (
	CloseReplaced     = 4000 // a newer hello of the agent took over its connection
	CloseUnauthorized = 4401 // not an active agent key, or its key was revoked
	CloseNoHello      = 4408 // no hello within HelloTimeout
	CloseVersion      = 4409 // another protocol version
	CloseNotLeader    = 4503 // the server does not lead its installation now
	CloseTryAgain     = 1013 // the server could not check the agent's key: dial again
)

// The frame types of version 1 this package decodes.
const (
	TypeHello   = "hello"
	TypeWelcome = "welcome"
)

// ErrMalformed is a text frame that is not a JSON object with a type, or a known frame whose
// fields break its rules: the connection closes with 1007.
var ErrMalformed = errors.New("a malformed frame")

// maximumVersionLength bounds the agent's version string, as the record does.
const maximumVersionLength = 100

// TypeOf answers the type of a text frame, or ErrMalformed: not UTF-8, not a JSON object, no
// type.
func TypeOf(frame []byte) (string, error) {
	var envelope struct {
		Type *string `json:"type"`
	}
	if !utf8.Valid(frame) || !json.Valid(frame) || bytes.TrimSpace(frame)[0] != '{' {
		return "", ErrMalformed
	}
	if err := json.Unmarshal(frame, &envelope); err != nil || envelope.Type == nil || *envelope.Type == "" {
		return "", ErrMalformed
	}
	return *envelope.Type, nil
}

// Decode reads a text frame of the given type into frame and checks it.
func Decode(data []byte, frame interface{ validate() error }) error {
	// encoding/json replaces invalid UTF-8 with U+FFFD: a frame is checked before it is parsed.
	if !utf8.Valid(data) {
		return fmt.Errorf("%w: not UTF-8", ErrMalformed)
	}
	if err := json.Unmarshal(data, frame); err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if err := frame.validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	return nil
}

// Limits are an agent's sandbox limits.
type Limits struct {
	CPUs      float64 `json:"cpus"`
	Memory    int64   `json:"memory"`
	Processes int     `json:"processes"`
}

// Capacity is an agent's slots: Runs in all, Free of them free (B84).
type Capacity struct {
	Runs int `json:"runs"`
	Free int `json:"free"`
}

// RunFence names one assignment of a run: the run and its fence (B83).
type RunFence struct {
	Run   uuid.UUID `json:"run"`
	Fence int64     `json:"fence"`
}

// Hello is the agent's first frame (B82): its process's session and version, its limits and
// slots (none free yet), the runs whose slots it occupies, the runs it holds an outcome or a
// running sandbox of and the runs it stopped for a lost leader.
type Hello struct {
	Type      string            `json:"type"`
	Session   uuid.UUID         `json:"session"`
	Version   string            `json:"version"`
	Limits    Limits            `json:"limits"`
	Capacity  Capacity          `json:"capacity"`
	Occupied  []uuid.UUID       `json:"occupied"`
	Holding   []json.RawMessage `json:"holding"`
	Abandoned []RunFence        `json:"abandoned"`
}

func (h *Hello) validate() error {
	switch {
	case h.Type != TypeHello:
		return fmt.Errorf("type %q, not %q", h.Type, TypeHello)
	case h.Session == uuid.Nil:
		return errors.New("no session")
	case h.Version == "" || len(h.Version) > maximumVersionLength || !utf8.ValidString(h.Version) || strings.IndexFunc(h.Version, unicode.IsControl) >= 0:
		return errors.New("version: 1 to 100 bytes of UTF-8 without control characters")
	case h.Limits.CPUs <= 0 || h.Limits.Memory <= 0 || h.Limits.Processes <= 0:
		return errors.New("limits: cpus, memory and processes above 0")
	case h.Capacity.Runs < 0:
		return errors.New("capacity.runs below 0")
	case h.Capacity.Free != 0:
		return errors.New("capacity.free is 0 in a hello: the leader learns the free slots from capacity")
	}
	return nil
}

// Welcome is the leader's answer to a hello (B82): its epoch, the connection's generation, the
// grace of B85 and the agent's running runs to deliver again (B83, B86).
type Welcome struct {
	Type         string            `json:"type"`
	Epoch        int64             `json:"epoch"`
	Generation   int64             `json:"generation"`
	GraceSeconds int               `json:"graceSeconds"`
	Assignments  []json.RawMessage `json:"assignments"`
	PoolTargets  []json.RawMessage `json:"poolTargets"`
}

func (w *Welcome) validate() error {
	switch {
	case w.Type != TypeWelcome:
		return fmt.Errorf("type %q, not %q", w.Type, TypeWelcome)
	case w.Generation <= 0:
		return errors.New("generation 0")
	}
	return nil
}
