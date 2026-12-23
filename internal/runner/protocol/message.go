package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/govengers/builder/internal/cgroup"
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

// Started acknowledges, after the fact, that execve of the command succeeded; At is read when
// the runner's fork and exec returned and bounds neither the command's start nor its first
// instruction (B87, B99).
type Started struct {
	PID int       `json:"pid"`
	At  time.Time `json:"at"`
}

// Failed says the command could not be started: nothing of the job ran.
type Failed struct {
	Reason string `json:"reason"`
}

// Output is a piece of the command's standard output and error, which share one pipe; at most
// MaximumOutput bytes per frame.
type Output []byte

// MaximumOutput bounds one `output` frame (B87), below the bound of every frame.
const MaximumOutput = 64 << 10

// Exited ends the command: Status is its exit code, or 128 plus the signal that ended it; At is
// when the runner reaped it; Cut says the drain ended at its bound with a writer still holding
// the pipe, and the log says so in a line of its own; Evidence is what the runner read of its
// own cgroup after its last kill.
type Exited struct {
	Status   int       `json:"status"`
	Signal   int       `json:"signal"`
	At       time.Time `json:"at"`
	Cut      bool      `json:"cut"`
	Evidence Evidence  `json:"evidence"`
}

// Unknown is a figure of Evidence the runner could not read. It is never 0: a kill that cannot
// be counted is not a kill that did not happen.
const Unknown = cgroup.Unknown

// Evidence is what a sandbox's cgroup says of the command's end (B148): the entries of its
// cgroup.procs, the runner among them, the oom_kill of its memory.events and what it counted from
// the job to the command's end (B133), each Unknown when it could not be read. The zero value says
// no runner is in the cgroup, which no encoder sends.
type Evidence struct {
	Processes int   `json:"processes"`
	OOMKills  int64 `json:"oomKills"`
	Load      Load  `json:"load"`
}

// Load is the counters inside Evidence, held to the frames' own strictness.
type Load cgroup.Counters

// UnmarshalJSON refuses a counter that is missing: it would otherwise read as 0.
func (l *Load) UnmarshalJSON(data []byte) error {
	if err := checkStrictly(data, fieldNames(reflect.TypeFor[Load]())); err != nil {
		return fmt.Errorf("load: %w", err)
	}
	type fields Load // without this method
	return json.Unmarshal(data, (*fields)(l))
}

// UnreadEvidence is the evidence of a runner that could read nothing of its cgroup.
func UnreadEvidence() Evidence {
	return Evidence{Processes: Unknown, OOMKills: Unknown, Load: Load(cgroup.Uncounted())}
}

// UnmarshalJSON holds the object inside `exited` to the frames' own strictness: a field that is
// missing would otherwise read as 0.
func (e *Evidence) UnmarshalJSON(data []byte) error {
	if err := checkStrictly(data, fieldNames(reflect.TypeFor[Evidence]())); err != nil {
		return fmt.Errorf("evidence: %w", err)
	}
	type fields Evidence // without this method
	return json.Unmarshal(data, (*fields)(e))
}

// Echo answers a Probe with its nonce.
type Echo struct {
	Nonce uint64 `json:"nonce"`
}

// Job is the only job-specific data a sandbox receives (B87, B90): the command, the variables
// added to the container's fixed environment for it alone (a unit run's frozen Go environment,
// B120, comes only here) and, from version 2, the directory it runs in: a clean path relative to
// /workspace, empty for /workspace itself (B130). The runner checks the directory before execve
// and answers `failed` for one it refuses.
type Job struct {
	Command     []string `json:"command"`
	Environment []string `json:"environment"`
	Directory   string   `json:"directory"`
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

// MaximumGraceSeconds bounds Stop's grace; the agent waits for `exited` until 10 s after the
// grace and the drain's bound have passed (B88).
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

func (o Output) validate() error {
	if len(o) > MaximumOutput {
		return fmt.Errorf("output of %d bytes over %d", len(o), MaximumOutput)
	}
	return nil
}

func (e Exited) validate() error {
	if e.Status < 0 || e.Status > 255 || e.Signal < 0 || e.Signal > maximumSignal || e.At.IsZero() {
		return errors.New("exited needs a status of 0 to 255, a signal of 0 to 64 and a time")
	}
	return e.Evidence.validate()
}

// validate refuses a count the runner cannot have read: its own cgroup holds it.
func (e Evidence) validate() error {
	if (e.Processes < 1 && e.Processes != Unknown) || e.OOMKills < Unknown {
		return fmt.Errorf("evidence needs processes of at least 1 and oomKills of at least 0, or %d for unknown", Unknown)
	}
	load := reflect.ValueOf(e.Load)
	for index := range load.NumField() {
		if load.Field(index).Int() < Unknown {
			return fmt.Errorf("evidence needs counters of at least 0, or %d for unknown", Unknown)
		}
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
	if strings.ContainsRune(j.Directory, 0) {
		return errors.New("job's directory holds a NUL byte")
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
// decoder, so a sender's fault shows where it happens. Messages are values: a pointer to one
// would skip the encoding of its type (raw bytes, an empty payload, no null), so it is refused.
func Encode(message Message) (Frame, error) {
	if message == nil {
		return Frame{}, fmt.Errorf("encode: %w: no message", ErrBroken)
	}
	if reflect.ValueOf(message).Kind() == reflect.Pointer {
		return Frame{}, fmt.Errorf("encode %T: %w: a message is sent as a value, not a pointer", message, ErrBroken)
	}
	if err := message.validate(); err != nil {
		return Frame{}, fmt.Errorf("encode %s: %w: %w", message.frameType(), ErrBroken, err)
	}
	var payload []byte
	switch typed := message.(type) {
	case Output:
		payload = typed
	case Release:
		payload = nil
	case Job:
		if typed.Environment == nil {
			typed.Environment = []string{} // the strict decoder takes no null
		}
		encoded, err := json.Marshal(typed)
		if err != nil {
			return Frame{}, fmt.Errorf("encode %s: %w", message.frameType(), err)
		}
		payload = encoded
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
		output := Output(bytes.Clone(frame.Payload))
		if err := output.validate(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrBroken, err)
		}
		return output, nil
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

// decodeJSON accepts exactly one JSON object holding every field of the message exactly once,
// spelt exactly as its tag, with no null anywhere and nothing after it: encoding/json alone would
// fill a missing field with its zero value, match names without regard to case and keep the last
// of duplicate keys. A field the version does not know is a broken frame, not something to skip.
func decodeJSON[M Message](frame Frame) (Message, error) {
	var message M
	if err := checkStrictly(frame.Payload, fieldNames(reflect.TypeOf(message))); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrBroken, frame.Type, err)
	}
	if err := json.Unmarshal(frame.Payload, &message); err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrBroken, frame.Type, err)
	}
	if err := message.validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBroken, err)
	}
	return message, nil
}

// fieldNames are the JSON names of a message's fields.
func fieldNames(messageType reflect.Type) []string {
	names := make([]string, 0, messageType.NumField())
	for index := range messageType.NumField() {
		name, _, _ := strings.Cut(messageType.Field(index).Tag.Get("json"), ",")
		names = append(names, name)
	}
	return names
}

// checkStrictly walks the payload's tokens: one object whose keys are exactly names, each once,
// whose values hold no null, and nothing after it.
func checkStrictly(payload []byte, names []string) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return errors.New("the payload is not a JSON object")
	}
	seen := make(map[string]bool, len(names))
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("read a key: %w", err)
		}
		key, _ := token.(string)
		if !slices.Contains(names, key) || seen[key] {
			return fmt.Errorf("unknown or repeated field %q", key)
		}
		seen[key] = true
		if err := skipValueWithoutNull(decoder); err != nil {
			return fmt.Errorf("field %q: %w", key, err)
		}
	}
	if _, err := decoder.Token(); err != nil {
		return fmt.Errorf("end of the object: %w", err)
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("data after the object")
	}
	if len(seen) != len(names) {
		return fmt.Errorf("fields missing: the frame needs %v", names)
	}
	return nil
}

// skipValueWithoutNull reads one value, arrays and objects with all they hold, and refuses null.
func skipValueWithoutNull(decoder *json.Decoder) error {
	depth := 0
	for {
		token, err := decoder.Token()
		if err != nil {
			return fmt.Errorf("read a value: %w", err)
		}
		switch token {
		case nil:
			return errors.New("null")
		case json.Delim('['), json.Delim('{'):
			depth++
		case json.Delim(']'), json.Delim('}'):
			depth--
		}
		if depth == 0 {
			return nil
		}
	}
}
