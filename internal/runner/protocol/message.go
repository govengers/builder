package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Message is the decoded payload of one frame.
type Message interface {
	frameType() Type
	validate() error
}

// Hello is the runner's first frame on its connection.
type Hello struct {
	Version int `json:"version"`
	PID     int `json:"pid"`
}

// Started acknowledges that execve of the command succeeded; At is read when the start returned,
// an upper bound of the command's start, not of its first instruction (B87, B99).
type Started struct {
	PID int       `json:"pid"`
	At  time.Time `json:"at"`
}

// Failed says the command could not be started: nothing of the job ran.
type Failed struct {
	Reason string `json:"reason"`
}

// Output is a piece of the command's standard output and error, which share one pipe.
type Output []byte

// Exited ends the command: Status is its exit code, or 128 plus the signal that ended it; At is
// when the runner reaped it; Cut says the drain ended at its bound with a writer still holding
// the pipe, and the log says so in a line of its own.
type Exited struct {
	Status int       `json:"status"`
	Signal int       `json:"signal"`
	At     time.Time `json:"at"`
	Cut    bool      `json:"cut"`
}

// Echo answers a Probe with its nonce.
type Echo struct {
	Nonce uint64 `json:"nonce"`
}

// Job is the only job-specific data a sandbox receives (B87, B90): the command and the variables
// added to the container's fixed environment for it alone.
type Job struct {
	Command     []string `json:"command"`
	Environment []string `json:"environment"`
}

// Stop asks for SIGTERM to the command's process group and SIGKILL after GraceSeconds.
type Stop struct {
	GraceSeconds int `json:"graceSeconds"`
}

// Release lets the runner exit once the agent no longer needs it.
type Release struct{}

// Probe asks the runner to echo Nonce at once (B88).
type Probe struct {
	Nonce uint64 `json:"nonce"`
}

// MaximumGraceSeconds bounds Stop's grace; the agent waits 10 s for `exited` after a stop (B88).
const MaximumGraceSeconds = 3600

// maximumSignal is the highest signal number on Linux.
const maximumSignal = 64

func (Hello) frameType() Type   { return TypeHello }
func (Started) frameType() Type { return TypeStarted }
func (Failed) frameType() Type  { return TypeFailed }
func (Output) frameType() Type  { return TypeOutput }
func (Exited) frameType() Type  { return TypeExited }
func (Echo) frameType() Type    { return TypeEcho }
func (Job) frameType() Type     { return TypeJob }
func (Stop) frameType() Type    { return TypeStop }
func (Release) frameType() Type { return TypeRelease }
func (Probe) frameType() Type   { return TypeProbe }

func (h Hello) validate() error {
	if h.Version < 1 || h.PID < 1 {
		return errors.New("hello needs a version and a pid")
	}
	return nil
}

func (s Started) validate() error {
	if s.PID < 1 || s.At.IsZero() {
		return errors.New("started needs a pid and a time")
	}
	return nil
}

func (f Failed) validate() error {
	if f.Reason == "" {
		return errors.New("failed needs a reason")
	}
	return nil
}

func (Output) validate() error { return nil }

func (e Exited) validate() error {
	if e.Status < 0 || e.Status > 255 || e.Signal < 0 || e.Signal > maximumSignal || e.At.IsZero() {
		return errors.New("exited needs a status of 0 to 255, a signal of 0 to 64 and a time")
	}
	return nil
}

func (Echo) validate() error { return nil }

func (j Job) validate() error {
	if len(j.Command) == 0 || j.Command[0] == "" {
		return errors.New("job needs a command")
	}
	for _, argument := range j.Command {
		if strings.ContainsRune(argument, 0) {
			return errors.New("job's command holds a NUL byte")
		}
	}
	for _, variable := range j.Environment {
		name, _, found := strings.Cut(variable, "=")
		if !found || name == "" || strings.ContainsRune(variable, 0) {
			return fmt.Errorf("job's variable %q is not NAME=value", variable)
		}
	}
	return nil
}

func (s Stop) validate() error {
	if s.GraceSeconds < 0 || s.GraceSeconds > MaximumGraceSeconds {
		return fmt.Errorf("stop's grace %d is outside 0 to %d seconds", s.GraceSeconds, MaximumGraceSeconds)
	}
	return nil
}

func (Release) validate() error { return nil }
func (Probe) validate() error   { return nil }

// Encode turns a message into its frame; it refuses a message that would not pass the peer's
// decoder, so a sender's fault shows where it happens.
func Encode(message Message) (Frame, error) {
	if err := message.validate(); err != nil {
		return Frame{}, fmt.Errorf("encode %s: %w: %w", message.frameType(), ErrBroken, err)
	}
	var payload []byte
	switch typed := message.(type) {
	case Output:
		payload = typed
	case Release:
		payload = nil
	default:
		encoded, err := json.Marshal(message)
		if err != nil {
			return Frame{}, fmt.Errorf("encode %s: %w", message.frameType(), err)
		}
		payload = encoded
	}
	if len(payload) > MaximumPayload {
		return Frame{}, fmt.Errorf("encode %s: %w", message.frameType(), ErrTooLarge)
	}
	return Frame{Type: message.frameType(), Payload: payload}, nil
}

// DecodeFromRunner decodes a frame the agent received: only the runner's types are accepted.
func DecodeFromRunner(frame Frame) (Message, error) {
	switch frame.Type {
	case TypeHello:
		return decodeJSON[Hello](frame)
	case TypeStarted:
		return decodeJSON[Started](frame)
	case TypeFailed:
		return decodeJSON[Failed](frame)
	case TypeOutput:
		return Output(bytes.Clone(frame.Payload)), nil
	case TypeExited:
		return decodeJSON[Exited](frame)
	case TypeEcho:
		return decodeJSON[Echo](frame)
	default:
		return nil, fmt.Errorf("%w: %s from the runner", ErrBroken, frame.Type)
	}
}

// DecodeFromAgent decodes a frame the runner received: only the agent's types are accepted.
func DecodeFromAgent(frame Frame) (Message, error) {
	switch frame.Type {
	case TypeJob:
		return decodeJSON[Job](frame)
	case TypeStop:
		return decodeJSON[Stop](frame)
	case TypeRelease:
		if len(frame.Payload) != 0 {
			return nil, fmt.Errorf("%w: release with a payload", ErrBroken)
		}
		return Release{}, nil
	case TypeProbe:
		return decodeJSON[Probe](frame)
	default:
		return nil, fmt.Errorf("%w: %s from the agent", ErrBroken, frame.Type)
	}
}

// decodeJSON accepts exactly one JSON object of the message's fields and nothing after it: a
// field the version does not know is a broken frame, not something to skip.
func decodeJSON[M Message](frame Frame) (Message, error) {
	var message M
	if !bytes.HasPrefix(bytes.TrimLeft(frame.Payload, " \t\r\n"), []byte("{")) {
		return nil, fmt.Errorf("%w: %s: the payload is not a JSON object", ErrBroken, frame.Type)
	}
	decoder := json.NewDecoder(bytes.NewReader(frame.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&message); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrBroken, frame.Type, err)
	}
	if decoder.More() || decoder.InputOffset() != int64(len(bytes.TrimRight(frame.Payload, " \t\r\n"))) {
		return nil, fmt.Errorf("%w: %s: data after the object", ErrBroken, frame.Type)
	}
	if err := message.validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBroken, err)
	}
	return message, nil
}
