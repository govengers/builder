// Package follow reads the log of a run from the server's log stream (B72): the bytes from an
// offset, then live, then the end frame with the verdict. A dropped or silent connection is
// resumed at the offset reached; a verdict is only ever read from the end frame, never inferred
// from a closed connection.
package follow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/gorilla/websocket"
)

// ErrRefused is a log stream the server refused: at the handshake (an unknown run, a wrong API
// key) or by closing it with a policy violation (1008, an offset beyond the log); asking again
// would be refused again.
var ErrRefused = errors.New("the server refused the log stream")

// ErrProtocol is a stream that breaks B72's frame format; a new connection would not mend it.
var ErrProtocol = errors.New("the log stream broke its protocol")

// End is the end frame of a run's log: the run has ended and every byte up to Offset was sent.
type End struct {
	State    string `json:"state"`
	Verdict  string `json:"verdict"`
	ExitCode *int   `json:"exitCode"`
	// TimedOut is a red run by its timeout (B132); a server before it sends none.
	TimedOut bool  `json:"timedOut"`
	Offset   int64 `json:"offset"`
}

// frame is the shape of every text frame; Type tells them apart.
type frame struct {
	Type string `json:"type"`
	End
}

const frameTypeEnd = "end"

// Options configure a Follower. Zero durations and counts take the defaults.
type Options struct {
	// ServerURL is the server's base URL (http or https); the stream is
	// `<ServerURL>/api/v1/runs/{id}/log` over ws or wss.
	ServerURL string
	APIKey    string
	// MaximumAttempts bounds the connections in a row that end without a byte of progress
	// (default 6).
	MaximumAttempts int
	// InitialBackoff is the wait after the first failed connection (default 200 ms); it doubles
	// up to MaximumBackoff (default 5 s).
	InitialBackoff time.Duration
	MaximumBackoff time.Duration
	// IdleTimeout is how long a connection may stay silent, neither data nor ping, before it is
	// given up and resumed (default 75 s: the server pings every 30 s, B72).
	IdleTimeout      time.Duration
	HandshakeTimeout time.Duration // default 10 s
}

const (
	defaultMaximumAttempts  = 6
	defaultInitialBackoff   = 200 * time.Millisecond
	defaultMaximumBackoff   = 5 * time.Second
	defaultIdleTimeout      = 75 * time.Second
	defaultHandshakeTimeout = 10 * time.Second
	pongTimeout             = 5 * time.Second
	copyBufferBytes         = 32 << 10
	maximumTextFrameBytes   = 64 << 10
)

// Follower reads log streams of one server with one API key.
type Follower struct {
	options Options
	base    *url.URL
	dialer  *websocket.Dialer
}

// New answers a Follower, or an error for a missing key or a server URL that is not http or
// https.
func New(options *Options) (*Follower, error) {
	if options == nil || options.APIKey == "" {
		return nil, errors.New("follow: APIKey is required")
	}
	resolved := *options
	base, err := streamBase(resolved.ServerURL)
	if err != nil {
		return nil, err
	}
	applyDefaults(&resolved)
	return &Follower{
		options: resolved,
		base:    base,
		dialer:  &websocket.Dialer{HandshakeTimeout: resolved.HandshakeTimeout, Proxy: http.ProxyFromEnvironment},
	}, nil
}

func streamBase(serverURL string) (*url.URL, error) {
	base, err := url.Parse(serverURL)
	if err != nil {
		return nil, fmt.Errorf("follow: server URL %q: %w", serverURL, err)
	}
	switch base.Scheme {
	case "http":
		base.Scheme = "ws"
	case "https":
		base.Scheme = "wss"
	default:
		return nil, fmt.Errorf("follow: server URL %q is not http or https", serverURL)
	}
	return base, nil
}

func applyDefaults(options *Options) {
	if options.MaximumAttempts <= 0 {
		options.MaximumAttempts = defaultMaximumAttempts
	}
	if options.InitialBackoff <= 0 {
		options.InitialBackoff = defaultInitialBackoff
	}
	if options.MaximumBackoff <= 0 {
		options.MaximumBackoff = defaultMaximumBackoff
	}
	if options.IdleTimeout <= 0 {
		options.IdleTimeout = defaultIdleTimeout
	}
	if options.HandshakeTimeout <= 0 {
		options.HandshakeTimeout = defaultHandshakeTimeout
	}
}

// Connected hears of each connection to the log stream once its handshake succeeded: the offset
// it reads from and its attempt, counting every connection tried for this Follow from 1.
type Connected func(offset int64, attempt int)

// Follow writes the log of the run to output, starting at offset, until the end frame, and
// answers it. A connection that drops or stays silent is resumed at the offset reached, after a
// backoff; MaximumAttempts connections in a row without progress give up with the last error.
// A refused handshake answers ErrRefused at once, a cancelled ctx its error. connected, when not
// nil, hears of every connection that opened.
func (f *Follower) Follow(ctx context.Context, runID string, offset int64, output io.Writer, connected Connected) (End, error) {
	failures := 0
	for attempt := 1; ; attempt++ {
		reached, end, err := f.stream(ctx, runID, offset, output, func() {
			if connected != nil {
				connected(offset, attempt)
			}
		})
		if err == nil && end.Offset == reached {
			return end, nil
		}
		if err == nil {
			err = &resumableError{cause: fmt.Errorf("the end frame names offset %d, the stream reached %d", end.Offset, reached)}
		}
		if ctx.Err() != nil {
			return End{}, ctx.Err()
		}
		if !resumable(err) {
			return End{}, err
		}
		if reached > offset {
			failures = 0
		}
		offset = reached
		failures++
		if failures >= f.options.MaximumAttempts {
			return End{}, fmt.Errorf("follow run %s: gave up after %d attempts at offset %d: %w", runID, failures, offset, err)
		}
		if err := f.wait(ctx, failures); err != nil {
			return End{}, err
		}
	}
}

// resumableError is a connection that failed in a way a new connection may not.
type resumableError struct{ cause error }

func (e *resumableError) Error() string { return e.cause.Error() }
func (e *resumableError) Unwrap() error { return e.cause }

func resumable(err error) bool {
	var resumableFailure *resumableError
	return errors.As(err, &resumableFailure)
}

// stream reads one connection: the bytes from offset until the end frame or a failure; opened
// runs once the handshake succeeded. It answers the offset reached either way.
func (f *Follower) stream(ctx context.Context, runID string, offset int64, output io.Writer, opened func()) (int64, End, error) {
	connection, err := f.dial(ctx, runID, offset)
	if err != nil {
		return offset, End{}, err
	}
	opened()
	defer func() { _ = connection.Close() }() // the stream is read-only; a close error says nothing
	stopClosing := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stopClosing()

	reader := &frameReader{connection: connection, idleTimeout: f.options.IdleTimeout}
	reader.prepare()
	for {
		end, written, err := reader.next(output)
		offset += written
		if err != nil || end != nil {
			return offset, valueOf(end), err
		}
	}
}

func valueOf(end *End) End {
	if end == nil {
		return End{}
	}
	return *end
}

func (f *Follower) dial(ctx context.Context, runID string, offset int64) (*websocket.Conn, error) {
	address := f.base.JoinPath("api", "v1", "runs", runID, "log")
	address.RawQuery = url.Values{"offset": {strconv.FormatInt(offset, 10)}}.Encode()
	header := http.Header{"Authorization": {"Bearer " + f.options.APIKey}}
	connection, response, err := f.dialer.DialContext(ctx, address.String(), header)
	if response != nil && response.Body != nil {
		_ = response.Body.Close() // the handshake's body is not read
	}
	if err == nil {
		return connection, nil
	}
	if response != nil && refusedStatus(response.StatusCode) {
		return nil, fmt.Errorf("log stream of run %s: HTTP %d: %w", runID, response.StatusCode, ErrRefused)
	}
	return nil, &resumableError{cause: fmt.Errorf("connect to the log stream of run %s: %w", runID, err)}
}

// refusedStatus is a handshake answer that a retry would get again (RES-002).
func refusedStatus(status int) bool {
	return status >= 400 && status < 500 && status != http.StatusTooManyRequests
}

func (f *Follower) wait(ctx context.Context, failures int) error {
	backoff := min(f.options.InitialBackoff<<(failures-1), f.options.MaximumBackoff)
	backoff += rand.N(backoff/5 + 1) //nolint:gosec // G404: jitter needs no cryptographic randomness
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// frameReader reads the frames of one connection. Every frame and every ping pushes the read
// deadline out by the idle timeout: a deadline, not a poll (B1).
type frameReader struct {
	connection  *websocket.Conn
	idleTimeout time.Duration
}

func (r *frameReader) prepare() {
	r.extendDeadline()
	r.connection.SetPingHandler(func(data string) error {
		r.extendDeadline()
		err := r.connection.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(pongTimeout))
		if errors.Is(err, websocket.ErrCloseSent) {
			return nil
		}
		return err
	})
}

func (r *frameReader) extendDeadline() {
	_ = r.connection.SetReadDeadline(time.Now().Add(r.idleTimeout)) // fails only on a closed connection, which the next read reports
}

// next copies the next binary frame to output as it arrives, however large (a replay of the
// whole log is one frame, B71), and answers how many bytes it wrote; or it answers the end
// frame. Unknown text frame types are skipped, so the server may add some; a text frame that is
// no JSON is a protocol error, which no new connection mends.
func (r *frameReader) next(output io.Writer) (*End, int64, error) {
	for {
		messageType, message, err := r.connection.NextReader()
		var closeError *websocket.CloseError
		if errors.As(err, &closeError) && closeError.Code == websocket.ClosePolicyViolation {
			// The server's final no, such as "offset beyond the log": asking again gets it again.
			return nil, 0, fmt.Errorf("%w: %s", ErrRefused, closeError.Text)
		}
		if err != nil {
			return nil, 0, &resumableError{cause: fmt.Errorf("read the log stream: %w", err)}
		}
		r.extendDeadline()
		switch messageType {
		case websocket.BinaryMessage:
			written, err := r.copyFrame(output, message)
			return nil, written, err
		case websocket.TextMessage:
			end, err := r.readTextFrame(message)
			if err != nil || end != nil {
				return end, 0, err
			}
		}
	}
}

func (r *frameReader) copyFrame(output io.Writer, message io.Reader) (int64, error) {
	buffer := make([]byte, copyBufferBytes)
	var written int64
	for {
		read, readError := message.Read(buffer)
		if read > 0 {
			r.extendDeadline()
			if _, err := output.Write(buffer[:read]); err != nil {
				return written, fmt.Errorf("write the log: %w", err)
			}
			written += int64(read)
		}
		if errors.Is(readError, io.EOF) {
			return written, nil
		}
		if readError != nil {
			return written, &resumableError{cause: fmt.Errorf("read the log stream: %w", readError)}
		}
	}
}

func (r *frameReader) readTextFrame(message io.Reader) (*End, error) {
	data, err := io.ReadAll(io.LimitReader(message, maximumTextFrameBytes+1))
	if err != nil {
		return nil, &resumableError{cause: fmt.Errorf("read the log stream: %w", err)}
	}
	if len(data) > maximumTextFrameBytes {
		return nil, fmt.Errorf("%w: a text frame over %d bytes", ErrProtocol, maximumTextFrameBytes)
	}
	var received frame
	if err := json.Unmarshal(data, &received); err != nil {
		return nil, fmt.Errorf("%w: a text frame that is no JSON object: %w", ErrProtocol, err)
	}
	if received.Type != frameTypeEnd {
		return nil, nil //nolint:nilnil // an unknown frame type: no end, no error, the caller reads on
	}
	return &received.End, nil
}
