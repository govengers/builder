// Package protocol is the agent socket's wire format (design B82): the subprotocol, the close
// codes and the text frames, one JSON object each with a type. The server's hub and the agent
// (W8e) share it. Binary frames carry log bytes (B89).
package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Subprotocol is the WebSocket subprotocol of version 1; another version is refused with
// CloseVersion.
const Subprotocol = "builder-agent.1"

// Route is the path of the agents' socket on the server (B82), which the agent dials.
const Route = "/api/v1/agents/socket"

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
	TypeHello    = "hello"
	TypeWelcome  = "welcome"
	TypeCapacity = "capacity"
	TypeAssign   = "assign"
	TypeAccepted = "accepted"
	TypeStarted  = "started"
	TypeFinished = "finished"
	TypeReleased = "released"
	TypeSettled  = "settled"
	TypeResend   = "resend"
	TypeLogEnd   = "logEnd"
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

// Held is an entry of a hello's holding list (B86): a run with its fence and, when the agent kept
// its outcome, the outcome and the digest of the image it ran.
type Held struct {
	Run      uuid.UUID       `json:"run"`
	Fence    int64           `json:"fence"`
	Outcome  *Outcome        `json:"outcome"`
	Digest   string          `json:"digest"`
	LogBytes int64           `json:"logBytes"`
	Stages   json.RawMessage `json:"stages"`
}

// HeldRuns are the entries of the hello's holding list (B86).
func (h *Hello) HeldRuns() []Held {
	runs := make([]Held, 0, len(h.Holding))
	for _, held := range h.Holding {
		var entry Held
		if json.Unmarshal(held, &entry) == nil && entry.Run != uuid.Nil {
			runs = append(runs, entry)
		}
	}
	return runs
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
	for _, raw := range h.Holding {
		var held Held
		switch err := json.Unmarshal(raw, &held); {
		case err != nil:
			return fmt.Errorf("holding: %w", err)
		case held.Run == uuid.Nil || held.Fence <= 0:
			return errors.New("holding: each entry names a run and its fence")
		case held.LogBytes < 0 || held.LogBytes > MaximumLogBytes:
			return fmt.Errorf("holding: run %s's logBytes outside 0 to %d", held.Run, MaximumLogBytes)
		}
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
	Assignments  []Assign          `json:"assignments"`
	PoolTargets  []json.RawMessage `json:"poolTargets"`
	// WorkspaceBounds are the leader's configured bounds of a workspace (B71, B82): the agent's
	// writer refuses a tree past them (B92), and checks out nothing before a welcome named them.
	// Nil is a leader older than the bounds: its welcome is taken, its runs refused at their
	// checkout. Version 2 of the protocol makes them required.
	WorkspaceBounds *WorkspaceBounds `json:"workspaceBounds,omitempty"`
}

// WorkspaceBounds are B71's bounds of a workspace: its files and its bytes.
type WorkspaceBounds struct {
	MaximumFiles int64 `json:"maximumFiles"`
	MaximumBytes int64 `json:"maximumBytes"`
}

func (w *Welcome) validate() error {
	switch {
	case w.Type != TypeWelcome:
		return fmt.Errorf("type %q, not %q", w.Type, TypeWelcome)
	case w.Generation <= 0:
		return errors.New("generation 0")
	case w.WorkspaceBounds != nil && (w.WorkspaceBounds.MaximumFiles <= 0 || w.WorkspaceBounds.MaximumBytes <= 0):
		return errors.New("workspace bounds that are not positive")
	}
	return nil
}

// CapacityReport is an agent's slots (B84): Free of Runs free when it counted, SeenSeq the
// highest assign sequence of the connection it had processed then, and the runs whose slots it
// occupies.
type CapacityReport struct {
	Type     string      `json:"type"`
	Runs     int         `json:"runs"`
	Free     int         `json:"free"`
	SeenSeq  int64       `json:"seenSeq"`
	Occupied []uuid.UUID `json:"occupied"`
}

func (c *CapacityReport) validate() error {
	switch {
	case c.Type != TypeCapacity:
		return fmt.Errorf("type %q, not %q", c.Type, TypeCapacity)
	case c.Runs < 0 || c.Free < 0 || c.Free > c.Runs:
		return errors.New("capacity: 0 <= free <= runs")
	case c.SeenSeq < 0:
		return errors.New("seenSeq below 0")
	}
	return nil
}

// Assign gives an agent a run (B83): its fence, the sequence of the connection's assignments
// (0 in welcome), what it runs and the bytes of its log the leader has.
type Assign struct {
	Type     string            `json:"type"`
	Run      uuid.UUID         `json:"run"`
	Fence    int64             `json:"fence"`
	Seq      int64             `json:"seq"`
	Project  uuid.UUID         `json:"project"`
	Commit   string            `json:"commit"`
	Tree     string            `json:"tree"`
	Image    string            `json:"image"`
	Command  []string          `json:"command"`
	Timeout  int64             `json:"timeout"` // seconds
	Manifest []ManifestImage   `json:"manifest"`
	Fixtures []json.RawMessage `json:"fixtures"`
	LogBytes int64             `json:"logBytes"`
}

func (a *Assign) validate() error {
	if a.Type != TypeAssign || a.Run == uuid.Nil || a.Fence <= 0 {
		return errors.New("assign: a run and its fence")
	}
	return nil
}

// ManifestImage is one image of a run's manifest (B83): its reference and the digest the leader
// resolved, empty while no pool report named one (the agent's current digest then).
type ManifestImage struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest"`
}

// RunEvent is a frame of an agent about one assignment: accepted, started (B87).
type RunEvent struct {
	Type    string    `json:"type"`
	Run     uuid.UUID `json:"run"`
	Fence   int64     `json:"fence"`
	Sandbox string    `json:"sandbox,omitempty"` // accepted: ready or cold
	At      time.Time `json:"at"`
}

func (e *RunEvent) validate() error {
	// a zero at would record delivered_at 0001-01-01 and observe a launch of 0 s
	if (e.Type != TypeAccepted && e.Type != TypeStarted) || e.Run == uuid.Nil || e.Fence <= 0 || e.At.IsZero() {
		return errors.New("an accepted or started frame names a run, its fence and when it happened")
	}
	return nil
}

// Outcome is a run's verdict as an agent decided it (B63, B88).
type Outcome struct {
	Verdict  string `json:"verdict"`
	ExitCode *int   `json:"exitCode"`
	Summary  string `json:"summary"`
}

// Finished is an agent's verdict of its assignment (B86): the outcome, the digest of the image it
// ran, its log's length and its stage times.
type Finished struct {
	Type     string          `json:"type"`
	Run      uuid.UUID       `json:"run"`
	Fence    int64           `json:"fence"`
	Outcome  Outcome         `json:"outcome"`
	Digest   string          `json:"digest"`
	LogBytes int64           `json:"logBytes"`
	Stages   json.RawMessage `json:"stages"`
}

func (f *Finished) validate() error {
	if f.Type != TypeFinished || f.Run == uuid.Nil || f.Fence <= 0 || f.LogBytes < 0 || f.LogBytes > MaximumLogBytes {
		return fmt.Errorf("finished: a run, its fence and its log's length, 0 to %d", MaximumLogBytes)
	}
	return nil
}

// MaximumLogBytes is the longest a run's log is (B71): its first 15 MiB, the line that says how
// much was cut and its last mebibyte. The agent's file and the leader's copy share it.
const MaximumLogBytes = 15<<20 + 1<<20 + 4096

// Released says an agent removed the sandbox of an assignment (B84): its slot is free.
type Released struct {
	Type    string          `json:"type"`
	Run     uuid.UUID       `json:"run"`
	Fence   int64           `json:"fence"`
	Sandbox string          `json:"sandbox"`
	Facts   json.RawMessage `json:"facts"`
}

func (r *Released) validate() error {
	if r.Type != TypeReleased || r.Run == uuid.Nil || r.Fence <= 0 {
		return errors.New("released: a run and its fence")
	}
	return nil
}

// Settled tells an agent that a run of its assignment ended in the record (B83): it stops an
// active pair.
type Settled struct {
	Type  string    `json:"type"`
	Run   uuid.UUID `json:"run"`
	Fence int64     `json:"fence"`
	State string    `json:"state"`
}

func (s *Settled) validate() error {
	if s.Type != TypeSettled || s.Run == uuid.Nil {
		return errors.New("settled: a run")
	}
	return nil
}

// Resend asks the agent for a run's log from offset on: the leader's copy ends there (B89).
type Resend struct {
	Type   string    `json:"type"`
	Run    uuid.UUID `json:"run"`
	Offset int64     `json:"offset"`
}

func (r *Resend) validate() error {
	if r.Type != TypeResend || r.Run == uuid.Nil || r.Offset < 0 {
		return errors.New("resend: a run and an offset")
	}
	return nil
}

// LogEnd is the agent's word that a run's log file is closed at bytes (B89): the leader's copy is
// complete once it has them.
type LogEnd struct {
	Type  string    `json:"type"`
	Run   uuid.UUID `json:"run"`
	Fence int64     `json:"fence"`
	Bytes int64     `json:"bytes"`
}

func (l *LogEnd) validate() error {
	if l.Type != TypeLogEnd || l.Run == uuid.Nil || l.Fence <= 0 || l.Bytes < 0 || l.Bytes > MaximumLogBytes {
		return errors.New("logEnd: a run, its fence and the log's length")
	}
	return nil
}

// LogHeader is the length of a log frame's header: 16 bytes run id, 8 bytes fence, 8 bytes
// offset, big-endian (B89).
const LogHeader = 32

// LogBytes is one binary frame of a run's log (B89): the bytes of the run's log of fence that
// begin at offset.
type LogBytes struct {
	Run    uuid.UUID
	Fence  int64
	Offset int64
	Data   []byte
}

// DecodeLog parses a binary frame; a frame shorter than its header, or with a fence or offset
// below its range, is ErrMalformed.
func DecodeLog(frame []byte) (LogBytes, error) {
	if len(frame) < LogHeader {
		return LogBytes{}, fmt.Errorf("%w: a log frame of %d bytes, shorter than its header", ErrMalformed, len(frame))
	}
	decoded := LogBytes{
		Fence: int64(binary.BigEndian.Uint64(frame[16:24])), Offset: int64(binary.BigEndian.Uint64(frame[24:32])), Data: frame[LogHeader:], //nolint:gosec // G115: a value above the range is refused below
	}
	copy(decoded.Run[:], frame[:16])
	if decoded.Run == uuid.Nil || decoded.Fence <= 0 || decoded.Offset < 0 {
		return LogBytes{}, fmt.Errorf("%w: a log frame needs a run, a fence and an offset", ErrMalformed)
	}
	return decoded, nil
}

// EncodeLog is the binary frame of log bytes.
func EncodeLog(log LogBytes) []byte {
	frame := make([]byte, LogHeader, LogHeader+len(log.Data))
	copy(frame, log.Run[:])
	binary.BigEndian.PutUint64(frame[16:24], uint64(log.Fence))  //nolint:gosec // G115: a fence is positive
	binary.BigEndian.PutUint64(frame[24:32], uint64(log.Offset)) //nolint:gosec // G115: an offset is not negative
	return append(frame, log.Data...)
}
