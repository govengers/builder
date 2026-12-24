//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

// tap watches the streams a proxy forwards: when the server answered each and when it ended,
// which is what a fault does to a caller, whatever the server's record says.
type tap struct {
	// stands reads what a server has sent so far: the stream stands once stood says so, with the
	// epoch the server named, and never will once gone does.
	stands func(sent []byte) (epoch int64, stood, gone bool)

	mutex   sync.Mutex
	streams []*tappedStream
}

// agentTap watches the agent's sockets, which stand with a whole welcome.
func agentTap() *tap { return &tap{stands: welcomed} }

// callerTap watches the callers' log streams, which stand with the upgrade.
func callerTap() *tap {
	return &tap{stands: func(sent []byte) (int64, bool, bool) {
		_, stood, gone := upgraded(sent)
		return 0, stood, gone
	}}
}

// upgraded answers what follows the server's upgrade to a WebSocket once its header is whole.
func upgraded(sent []byte) (after []byte, stood, gone bool) {
	const switching = "HTTP/1.1 101 "
	if !bytes.HasPrefix(sent, []byte(switching)) {
		return nil, false, len(sent) >= len(switching)
	}
	_, after, stood = bytes.Cut(sent, []byte("\r\n\r\n"))
	return after, stood, false
}

// welcomed reads the server's first message of an agent's socket, which has to be a welcome.
func welcomed(sent []byte) (epoch int64, stood, gone bool) {
	frames, stood, gone := upgraded(sent)
	if !stood {
		return 0, false, gone
	}
	message, whole := firstMessage(frames)
	if !whole {
		return 0, false, false
	}
	var welcome protocol.Welcome
	if protocol.Decode(message, &welcome) != nil || welcome.Type != protocol.TypeWelcome {
		return 0, false, true
	}
	return welcome.Epoch, true, false
}

// firstMessage puts the first message together from a server's WebSocket frames (RFC 6455, 5.2),
// which are not masked; control frames may come between its parts. A first message that is no
// text is empty, and so no welcome.
func firstMessage(frames []byte) (message []byte, whole bool) {
	const opcode, text = 0x0f, 0x1
	binaryFirst := false
	for len(frames) >= 2 {
		final, control, kind := frames[0]&0x80 != 0, frames[0]&0x08 != 0, frames[0]&opcode
		length, header := int(frames[1]&0x7f), 2
		switch {
		case length == 126 && len(frames) >= 4:
			length, header = int(binary.BigEndian.Uint16(frames[2:])), 4
		case length == 127 && len(frames) >= 10 && binary.BigEndian.Uint32(frames[2:]) == 0:
			length, header = int(binary.BigEndian.Uint32(frames[6:])), 10
		case length >= 126:
			return nil, false
		}
		if len(frames)-header < length {
			return nil, false
		}
		payload := frames[header : header+length]
		frames = frames[header+length:]
		if control {
			continue
		}
		binaryFirst = binaryFirst || (message == nil && kind != 0 && kind != text)
		message = append(message, payload...)
		if final {
			if binaryFirst {
				return nil, true
			}
			return message, true
		}
	}
	return nil, false
}

func (p *tap) over(dial func(ctx context.Context) (net.Conn, error)) func(ctx context.Context) (net.Conn, error) {
	return func(ctx context.Context) (net.Conn, error) {
		connection, err := dial(ctx)
		if err != nil {
			return nil, err
		}
		return &tappedStream{Conn: connection, tap: p}, nil
	}
}

// tappedStream is one connection to a server, a stream once the server answered it as one.
type tappedStream struct {
	net.Conn
	tap  *tap
	sent []byte // what the server sent, until it is known whether this is a stream; Read alone
	done bool   // Read alone

	epoch           int64 // guarded by the tap's mutex, like the times
	answered, ended time.Time
}

func (s *tappedStream) Read(buffer []byte) (int, error) {
	read, err := s.Conn.Read(buffer)
	var epoch int64
	var stood bool
	if !s.done {
		s.sent = append(s.sent, buffer[:read]...)
		var gone bool
		epoch, stood, gone = s.tap.stands(s.sent)
		if stood || gone {
			s.done, s.sent = true, nil
		}
	}
	s.tap.mutex.Lock()
	defer s.tap.mutex.Unlock()
	if stood {
		s.epoch, s.answered = epoch, time.Now()
		s.tap.streams = append(s.tap.streams, s)
	}
	if err != nil {
		s.end()
	}
	return read, err
}

func (s *tappedStream) Close() error {
	s.tap.mutex.Lock()
	s.end()
	s.tap.mutex.Unlock()
	return s.Conn.Close()
}

// end notes the first of both sides to end the stream; the tap's mutex is held.
func (s *tappedStream) end() {
	if s.ended.IsZero() {
		s.ended = time.Now()
	}
}

// standing are the streams that stood at a moment.
func (p *tap) standing(moment time.Time) []*tappedStream {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	var standing []*tappedStream
	for _, stream := range p.streams {
		if stream.answered.Before(moment) && (stream.ended.IsZero() || stream.ended.After(moment)) {
			standing = append(standing, stream)
		}
	}
	return standing
}

// requireLost fails unless every stream that stood at the fault ended within bound of it, and
// answers when the first of them did.
func (p *tap) requireLost(t *testing.T, what string, fault time.Time, bound time.Duration) (first time.Time) {
	t.Helper()
	stood := p.standing(fault)
	require.NotEmpty(t, stood, "%s stood at the fault", what)
	for _, stream := range stood {
		var ended time.Time
		require.Eventually(t, func() bool {
			p.mutex.Lock()
			defer p.mutex.Unlock()
			ended = stream.ended
			return !ended.IsZero()
		}, lateTakeover, 100*time.Millisecond, "%s is given up", what)
		t.Logf("%s was given up %s after the fault", what, ended.Sub(fault).Round(100*time.Millisecond))
		require.LessOrEqual(t, ended.Sub(fault), bound, "%s is given up", what)
		if first.IsZero() || ended.Before(first) {
			first = ended
		}
	}
	return first
}

// comeback is what has to stand again after a fault: a stream the server from answered within
// bound of since, an agent's with a welcome of epoch; a caller's names none, so its epoch is 0.
type comeback struct {
	what         string
	fault, since time.Time
	bound        time.Duration
	from         *builder
	epoch        int64
}

// requireBack fails unless the comeback happened.
func (p *tap) requireBack(t *testing.T, wanted comeback) {
	t.Helper()
	address := strings.TrimPrefix(wanted.from.serverURL, "http://")
	var answered time.Time
	require.Eventually(t, func() bool {
		p.mutex.Lock()
		defer p.mutex.Unlock()
		for _, stream := range p.streams {
			if stream.answered.After(wanted.fault) && stream.ended.IsZero() &&
				stream.epoch == wanted.epoch && stream.RemoteAddr().String() == address {
				answered = stream.answered
				return true
			}
		}
		return false
	}, lateTakeover, 100*time.Millisecond, "%s is back", wanted.what)
	t.Logf("%s was back %s into its time", wanted.what, answered.Sub(wanted.since).Round(100*time.Millisecond))
	require.LessOrEqual(t, answered.Sub(wanted.since), wanted.bound, "%s is back", wanted.what)
}

// requireKept fails when a stream that stood at since ended, or another one was opened.
func (p *tap) requireKept(t *testing.T, what string, since time.Time) {
	t.Helper()
	p.mutex.Lock()
	defer p.mutex.Unlock()
	stood := 0
	for _, stream := range p.streams {
		require.True(t, stream.answered.Before(since), "%s was opened anew", what)
		if stream.ended.IsZero() {
			stood++
		}
	}
	require.Positive(t, stood, "%s stands", what)
}
