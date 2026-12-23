package protocol_test

import (
	"bytes"
	"encoding/binary"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runner/protocol"
)

func TestEveryMessageTravelsThroughAFrameUnchanged(t *testing.T) {
	t.Parallel()
	moment := time.Date(2026, 12, 3, 12, 0, 0, 123456789, time.UTC)
	fromRunner := []protocol.Message{
		protocol.Hello{Version: protocol.Version, PID: 1},
		protocol.Started{PID: 7, At: moment},
		protocol.Failed{Reason: "exec: no such file"},
		protocol.Output("line\n\x00binary"),
		protocol.Exited{Status: 143, Signal: 15, At: moment, Cut: true, Evidence: protocol.Evidence{Processes: 1, OOMKills: 2}},
		protocol.Exited{At: moment, Evidence: protocol.Evidence{Processes: protocol.Unknown, OOMKills: protocol.Unknown}},
		protocol.Echo{Nonce: 42},
	}
	fromAgent := []protocol.Message{
		protocol.Job{Command: []string{"just", "check"}, Environment: []string{"BUILDER_RUN_ID=0193", "EMPTY="}},
		protocol.Stop{GraceSeconds: 5},
		protocol.Release{},
		protocol.Probe{Nonce: 1 << 63},
	}
	for _, message := range fromRunner {
		require.Equal(t, message, roundTrip(t, message, protocol.DecodeFromRunner))
	}
	for _, message := range fromAgent {
		require.Equal(t, message, roundTrip(t, message, protocol.DecodeFromAgent))
	}
	// A job without variables travels as an empty list: the strict decoder takes no null.
	require.Equal(t, protocol.Job{Command: []string{"true"}, Environment: []string{}},
		roundTrip(t, protocol.Job{Command: []string{"true"}}, protocol.DecodeFromAgent))
}

// A pointer satisfies Message too, but would skip the encoding of its type: *Release would send
// `{}`, *Output base64 JSON, *Job a null environment. Encode refuses every pointer form.
func TestAPointerToAMessageIsRefused(t *testing.T) {
	t.Parallel()
	moment := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	output := protocol.Output("line\n")
	for _, message := range []protocol.Message{
		&protocol.Hello{Version: protocol.Version, PID: 1},
		&protocol.Started{PID: 7, At: moment},
		&protocol.Failed{Reason: "exec: no such file"},
		&output,
		&protocol.Exited{Status: 0, At: moment, Evidence: protocol.Evidence{Processes: 1}},
		&protocol.Echo{Nonce: 1},
		&protocol.Job{Command: []string{"true"}},
		&protocol.Stop{GraceSeconds: 1},
		&protocol.Release{},
		&protocol.Probe{Nonce: 1},
		nil,
	} {
		_, err := protocol.Encode(message)
		require.ErrorIs(t, err, protocol.ErrBroken, "%T", message)
	}
}

func roundTrip(t *testing.T, message protocol.Message, decode func(protocol.Frame) (protocol.Message, error)) protocol.Message {
	t.Helper()
	frame, err := protocol.Encode(message)
	require.NoError(t, err)
	var wire bytes.Buffer
	require.NoError(t, protocol.WriteFrame(&wire, frame))
	read, err := protocol.ReadFrame(&wire)
	require.NoError(t, err)
	decoded, err := decode(read)
	require.NoError(t, err)
	return decoded
}

func TestAFrameOfTheOtherDirectionBreaksTheProtocol(t *testing.T) {
	t.Parallel()
	job, err := protocol.Encode(protocol.Job{Command: []string{"true"}})
	require.NoError(t, err)
	_, err = protocol.DecodeFromRunner(job)
	require.ErrorIs(t, err, protocol.ErrBroken)
	hello, err := protocol.Encode(protocol.Hello{Version: 1, PID: 1})
	require.NoError(t, err)
	_, err = protocol.DecodeFromAgent(hello)
	require.ErrorIs(t, err, protocol.ErrBroken)
}

func TestMalformedPayloadsBreakTheProtocol(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		frame protocol.Frame
	}{
		{"unknown type", protocol.Frame{Type: 0x7f, Payload: []byte("{}")}},
		{"unknown field", protocol.Frame{Type: protocol.TypeStop, Payload: []byte(`{"graceSeconds":1,"extra":true}`)}},
		{"data after the object", protocol.Frame{Type: protocol.TypeStop, Payload: []byte(`{"graceSeconds":1}{}`)}},
		{"null", protocol.Frame{Type: protocol.TypeProbe, Payload: []byte(`null`)}},
		{"not JSON", protocol.Frame{Type: protocol.TypeProbe, Payload: []byte(`nonce`)}},
		{"empty command", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":[],"environment":[],"directory":""}`)}},
		{"variable without a name", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["true"],"environment":["=x"],"directory":""}`)}},
		{"variable without a value sign", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["true"],"environment":["PATH"],"directory":""}`)}},
		{"NUL in an argument", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["a\u0000b"],"environment":[],"directory":""}`)}},
		{"NUL in the directory", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["true"],"environment":[],"directory":"a\u0000b"}`)}},
		{"missing directory", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["true"],"environment":[]}`)}},
		{"negative grace", protocol.Frame{Type: protocol.TypeStop, Payload: []byte(`{"graceSeconds":-1}`)}},
		{"grace over the bound", protocol.Frame{Type: protocol.TypeStop, Payload: []byte(`{"graceSeconds":3601}`)}},
		{"release with a payload", protocol.Frame{Type: protocol.TypeRelease, Payload: []byte(`{}`)}},
		{"wrong field type", protocol.Frame{Type: protocol.TypeProbe, Payload: []byte(`{"nonce":"1"}`)}},
		{"missing field", protocol.Frame{Type: protocol.TypeStop, Payload: []byte(`{}`)}},
		{"missing environment", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["true"],"directory":""}`)}},
		{"null scalar", protocol.Frame{Type: protocol.TypeStop, Payload: []byte(`{"graceSeconds":null}`)}},
		{"null environment", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["true"],"environment":null,"directory":""}`)}},
		{"null in an array", protocol.Frame{Type: protocol.TypeJob, Payload: []byte(`{"command":["true",null],"environment":[],"directory":""}`)}},
		{"duplicate key", protocol.Frame{Type: protocol.TypeStop, Payload: []byte(`{"graceSeconds":30,"graceSeconds":0}`)}},
		{"key in another case", protocol.Frame{Type: protocol.TypeProbe, Payload: []byte(`{"Nonce":1}`)}},
		{"trailing garbage", protocol.Frame{Type: protocol.TypeProbe, Payload: []byte(`{"nonce":1} x`)}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			_, err := protocol.DecodeFromAgent(testCase.frame)
			require.ErrorIs(t, err, protocol.ErrBroken)
		})
	}
}

func TestTheRunnersFramesAreValidated(t *testing.T) {
	t.Parallel()
	invalid := []protocol.Message{
		protocol.Hello{},
		protocol.Started{PID: 1},
		protocol.Failed{},
		protocol.Exited{Status: 256, At: time.Now(), Evidence: protocol.Evidence{Processes: 1}},
		protocol.Exited{Signal: 65, At: time.Now(), Evidence: protocol.Evidence{Processes: 1}},
		protocol.Exited{},
		protocol.Exited{At: time.Now()}, // evidence nobody filled in: no runner in its cgroup
		protocol.Exited{At: time.Now(), Evidence: protocol.Evidence{Processes: -2}},
		protocol.Exited{At: time.Now(), Evidence: protocol.Evidence{Processes: 1, OOMKills: -2}},
	}
	for _, message := range invalid {
		_, err := protocol.Encode(message)
		require.ErrorIs(t, err, protocol.ErrBroken, "%#v", message)
	}
}

// The evidence inside `exited` is as strict as a frame: a figure that is left out must not read
// as 0 kills (B148).
func TestAnIncompleteEvidenceBreaksTheProtocol(t *testing.T) {
	t.Parallel()
	exited := func(rest string) protocol.Frame {
		return protocol.Frame{Type: protocol.TypeExited, Payload: []byte(`{"status":0,"signal":0,"at":"2026-12-03T12:00:00Z","cut":false` + rest + `}`)}
	}
	const load = `{"usageMicros":1,"throttledMicros":-1,"periods":0,"throttledPeriods":0,"cpuSomeMicros":0,"cpuFullMicros":0,` +
		`"memorySomeMicros":0,"memoryFullMicros":0,"ioSomeMicros":0,"ioFullMicros":0,"memoryPeakBytes":-1}`
	_, err := protocol.DecodeFromRunner(exited(`,"evidence":{"processes":1,"oomKills":0,"load":` + load + `}`))
	require.NoError(t, err)
	for name, rest := range map[string]string{
		"no load, as version 3 sends":     `,"evidence":{"processes":1,"oomKills":0}`,
		"a counter left out":              `,"evidence":{"processes":1,"oomKills":0,"load":` + strings.Replace(load, `"periods":0,`, ``, 1) + `}`,
		"a counter below unknown":         `,"evidence":{"processes":1,"oomKills":0,"load":` + strings.Replace(load, `"periods":0`, `"periods":-2`, 1) + `}`,
		"no evidence, as version 2 sends": ``,
		"no oomKills":                     `,"evidence":{"processes":1}`,
		"no processes":                    `,"evidence":{"oomKills":0}`,
		"an empty object":                 `,"evidence":{}`,
		"null":                            `,"evidence":null`,
		"a null figure":                   `,"evidence":{"processes":1,"oomKills":null}`,
		"an unknown field":                `,"evidence":{"processes":1,"oomKills":0,"more":1}`,
		"a repeated field":                `,"evidence":{"processes":1,"oomKills":1,"oomKills":0}`,
		"another case":                    `,"evidence":{"processes":1,"oomkills":0}`,
		"not an object":                   `,"evidence":0`,
	} {
		_, err := protocol.DecodeFromRunner(exited(rest))
		require.ErrorIs(t, err, protocol.ErrBroken, name)
	}
}

func TestAFrameOverTheBoundIsRefusedBeforeItsPayloadIsRead(t *testing.T) {
	t.Parallel()
	header := []byte{byte(protocol.TypeOutput), 0, 0, 0, 0}
	binary.BigEndian.PutUint32(header[1:], protocol.MaximumPayload+1)
	_, err := protocol.ReadFrame(io.MultiReader(bytes.NewReader(header), neverEnding{}))
	require.ErrorIs(t, err, protocol.ErrTooLarge)

	err = protocol.WriteFrame(io.Discard, protocol.Frame{Type: protocol.TypeOutput, Payload: make([]byte, protocol.MaximumPayload+1)})
	require.ErrorIs(t, err, protocol.ErrTooLarge)
	largest := protocol.Frame{Type: protocol.TypeFailed, Payload: make([]byte, protocol.MaximumPayload)}
	var wire bytes.Buffer
	require.NoError(t, protocol.WriteFrame(&wire, largest))
	read, err := protocol.ReadFrame(&wire)
	require.NoError(t, err)
	require.Len(t, read.Payload, protocol.MaximumPayload)
}

// neverEnding would hand out bytes forever: a reader that trusted the header would hang on it.
type neverEnding struct{}

func (neverEnding) Read(buffer []byte) (int, error) { return len(buffer), nil }

func TestOutputHasItsOwnBoundInBothDirections(t *testing.T) {
	t.Parallel()
	_, err := protocol.Encode(protocol.Output(make([]byte, protocol.MaximumOutput+1)))
	require.ErrorIs(t, err, protocol.ErrBroken)
	_, err = protocol.DecodeFromRunner(protocol.Frame{Type: protocol.TypeOutput, Payload: make([]byte, protocol.MaximumOutput+1)})
	require.ErrorIs(t, err, protocol.ErrBroken)
	largest, err := protocol.Encode(protocol.Output(make([]byte, protocol.MaximumOutput)))
	require.NoError(t, err)
	_, err = protocol.DecodeFromRunner(largest)
	require.NoError(t, err)
}

func TestAJobWithoutVariablesTravelsAsAnEmptyList(t *testing.T) {
	t.Parallel()
	frame, err := protocol.Encode(protocol.Job{Command: []string{"true"}})
	require.NoError(t, err)
	require.JSONEq(t, `{"command":["true"],"environment":[],"directory":""}`, string(frame.Payload))
	_, err = protocol.DecodeFromAgent(frame)
	require.NoError(t, err)
}

func TestACleanCloseIsEOFAndACutFrameIsNot(t *testing.T) {
	t.Parallel()
	_, err := protocol.ReadFrame(strings.NewReader(""))
	require.ErrorIs(t, err, io.EOF)
	_, err = protocol.ReadFrame(strings.NewReader("\x04\x00"))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = protocol.ReadFrame(strings.NewReader("\x04\x00\x00\x00\x05abc"))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NotErrorIs(t, err, io.EOF)
}

// FuzzReadFrame: whatever arrives, the reader neither panics nor returns more than the bound, and
// a frame it accepts is written back byte for byte.
func FuzzReadFrame(f *testing.F) {
	f.Add([]byte("\x81\x00\x00\x00\x02{}"))
	f.Add([]byte("\x04\x00\x10\x00\x00"))
	f.Add([]byte("\x83\x00\x00\x00\x00\x84"))
	f.Fuzz(func(t *testing.T, wire []byte) {
		frame, err := protocol.ReadFrame(bytes.NewReader(wire))
		if err != nil {
			return
		}
		require.LessOrEqual(t, len(frame.Payload), protocol.MaximumPayload)
		var written bytes.Buffer
		require.NoError(t, protocol.WriteFrame(&written, frame))
		require.Equal(t, wire[:written.Len()], written.Bytes())
	})
}

// FuzzDecode: every frame either breaks the protocol or decodes to a message that encodes and
// decodes to itself, in both directions.
func FuzzDecode(f *testing.F) {
	f.Add(byte(protocol.TypeJob), []byte(`{"command":["sh","-c","exit 3"],"environment":["A=1"]}`))
	f.Add(byte(protocol.TypeStop), []byte(`{"graceSeconds":10}`))
	f.Add(byte(protocol.TypeProbe), []byte(`{"nonce":18446744073709551615}`))
	f.Add(byte(protocol.TypeExited), []byte(`{"status":0,"signal":0,"at":"2026-12-03T12:00:00Z","cut":false}`))
	f.Add(byte(protocol.TypeHello), []byte(`{"version":1,"pid":1}`))
	f.Fuzz(func(t *testing.T, frameType byte, payload []byte) {
		frame := protocol.Frame{Type: protocol.Type(frameType), Payload: payload}
		for _, decode := range []func(protocol.Frame) (protocol.Message, error){protocol.DecodeFromAgent, protocol.DecodeFromRunner} {
			message, err := decode(frame)
			if err != nil {
				require.ErrorIs(t, err, protocol.ErrBroken)
				continue
			}
			encoded, err := protocol.Encode(message)
			require.NoError(t, err)
			again, err := decode(encoded)
			require.NoError(t, err)
			require.Equal(t, normalised(message), normalised(again))
		}
	})
}

// normalised compares times by instant: JSON keeps the instant, not the location's name.
func normalised(message protocol.Message) protocol.Message {
	switch typed := message.(type) {
	case protocol.Started:
		typed.At = typed.At.UTC()
		return typed
	case protocol.Exited:
		typed.At = typed.At.UTC()
		return typed
	default:
		return message
	}
}
