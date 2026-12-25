// Package follow reads the log of a run from the server's log stream (B72): the bytes from an
// offset, then live, then the end frame with the verdict. A dropped or silent connection is
// resumed at the offset reached, also across a server that gives no answer for a while, as while it
// is replaced; a verdict is only ever read from the end frame, never inferred from a closed
// connection.
package follow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/govengers/builder/internal/netfail"
	"github.com/govengers/builder/internal/patience"
	"github.com/govengers/builder/internal/retryafter"
	"github.com/govengers/builder/internal/serverconn"
)

// ErrRefused is a log stream the server refused: at the handshake (an unknown run, a wrong API
// key) or by closing it with a policy violation (1008, an offset beyond the log); asking again
// would be refused again.
var ErrRefused = errors.New("the server refused the log stream")

// ErrProtocol is a stream that breaks B72's frame format; a new connection would not mend it.
var ErrProtocol = errors.New("the log stream broke its protocol")

// End is the end frame of a run's log: the run has ended and every byte up to Offset was sent.
type End struct {
	// Kind is "unit" or "build" for those logs, empty for a run's.
	Kind string `json:"kind"`
	// Attempt and Generation name the unit's or build's log that was read: the unit's attempt,
	// and how often that log had begun anew. A server before them sends none.
	Attempt    int    `json:"attempt"`
	Generation *int64 `json:"generation"`
	State      string `json:"state"`
	Verdict    string `json:"verdict"`
	ExitCode   *int   `json:"exitCode"`
	// TimedOut is a red run by its timeout (B132); a server before it sends none.
	TimedOut bool  `json:"timedOut"`
	Offset   int64 `json:"offset"`
}

// frame is the shape of every text frame; Type tells them apart.
type frame struct {
	Type string `json:"type"`
	End
	// Restarted is the opening frame's word that the log is another generation than the reader
	// named; Attempt and Generation name it there as at the end.
	Restarted bool `json:"restarted"`
}

const (
	frameTypeEnd    = "end"
	frameTypeOpened = "opened"
)

// restartedLine stands in the output where a log that began anew starts (B128).
const restartedLine = "\n[builder] the %s was taken back from its agent: the log above is not whole. The next agent's follows from its beginning\n"

// Unit names one unit attempt of a run, whose own log is followed instead of the run's (B128),
// or the run's build.
type Unit struct {
	// Name is the package's import path or directory; empty for the run's log.
	Name string
	// Attempt is the attempt, the newest for 0.
	Attempt int
	// Build asks for the whole log of the run's build instead.
	Build bool
}

// route is the log's route below the run's, and the query it takes.
func (u Unit) route(query url.Values) string {
	switch {
	case u.Build:
		return "build-log"
	case u.Name == "":
		return "log"
	}
	query.Set("unit", u.Name)
	if u.Attempt > 0 {
		query.Set("attempt", strconv.Itoa(u.Attempt))
	}
	return "unit-log"
}

// logKindHeader marks an answer of the unit's and the build's log route (B128).
const logKindHeader = "Builder-Log"

// ErrOlderServer is a server that has no route for a unit's or a build's log.
var ErrOlderServer = errors.New("the server is older than the logs of single units and builds; the run's log is `builder log <run id>`")

// Options configure a Follower. Zero durations and counts take the defaults.
type Options struct {
	// ServerURL is the server's base URL (http or https); the stream is
	// `<ServerURL>/api/v1/runs/{id}/log` over ws or wss.
	ServerURL string
	APIKey    string
	// Limits bound how long a follow goes on without progress: a byte of the log, the end frame,
	// or a connection that held for MaximumBackoff.
	patience.Limits
	// Unit is the unit whose log is followed, none for a run's log.
	Unit Unit
	// IdleTimeout is how long a connection may give no sign of life (data, ping or pong) before it
	// is given up and resumed (default 15 s, B72). After a third of it without a sign, and that
	// long after a connection opened at the latest, the follower pings, so that a quiet server
	// answers and a dead or frozen one is noticed. The bound holds once a pong was
	// seen in this follow: until then the way may not carry pings, and a connection has
	// unprovenFactor times as long. The time the output takes is no silence. The follower sends
	// pongs of its own every third of it, so that the server keeps a connection whose output
	// blocks.
	IdleTimeout      time.Duration
	HandshakeTimeout time.Duration // default 5 s
	// UserAgent, when set, is sent with every handshake.
	UserAgent string
	// Trust hears of a verified certificate and, after one, lets a follow that has not opened a
	// connection outlast one that does not verify; nil hears nothing.
	Trust *netfail.Trust
}

const (
	defaultIdleTimeout      = 15 * time.Second
	defaultHandshakeTimeout = 5 * time.Second
	// unprovenFactor stretches the idle timeout, to 75 s by default, while no pong has come: the
	// server's own pings come every 30 s.
	unprovenFactor        = 5
	pongTimeout           = 5 * time.Second
	copyBufferBytes       = 32 << 10
	maximumTextFrameBytes = 64 << 10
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
		// neither the URL nor the parser's error, which repeats it: it may carry a secret
		return nil, errors.New("follow: the server URL does not parse")
	}
	switch base.Scheme {
	case "http":
		base.Scheme = "ws"
	case "https":
		base.Scheme = "wss"
	default:
		return nil, errors.New("follow: the server URL is not http or https")
	}
	return base, nil
}

func applyDefaults(options *Options) {
	options.Limits = options.WithDefaults()
	if options.IdleTimeout <= 0 {
		options.IdleTimeout = defaultIdleTimeout
	}
	if options.HandshakeTimeout <= 0 {
		options.HandshakeTimeout = defaultHandshakeTimeout
	}
}

// Events hear of a follow's connections; each may be nil.
type Events struct {
	// Connected hears of each connection to the log stream once its handshake succeeded: the offset
	// it reads from and its attempt, counting every connection tried for this Follow from 1.
	Connected func(offset int64, attempt int)
	// Lost hears once that the server gives no answer, why, and for how long it is tried again.
	Lost func(cause error, patience time.Duration)
	// Back, when set, hears instead of Connected of the connection that opened after a Lost.
	Back func(offset int64, attempt int)
}

// Follow writes the log of the run to output, starting at offset, until the end frame, and
// answers it. A connection that drops or stays silent is resumed at the offset reached, as long
// as the Limits allow (see patience.Budget). A refused handshake answers ErrRefused at once, so
// does a name or certificate that fails before any connection opened, a cancelled ctx its error.
func (f *Follower) Follow(ctx context.Context, runID string, offset int64, output io.Writer, events Events) (End, error) {
	session := session{budget: patience.New(f.options.Limits), patience: f.options.Patience, events: events}
	followed := &target{run: runID, unit: f.options.Unit, output: output}
	session.doubt = f.options.Trust.Doubt()
	for attempt := 1; ; attempt++ {
		life := life{silentUntil: session.budget.Deadline(), ponged: &session.ponged}
		started := time.Now()
		bounded, stop := session.budget.Bound(ctx)
		connect := f.connect(bounded, followed, offset, func() { session.opened(offset, attempt) })
		reached, end, err := f.stream(ctx, followed, connect, offset, &life)
		cut := life.heard.IsZero() && session.budget.Over()
		stop()
		if err == nil && end.Offset == reached {
			return end, nil
		}
		if err == nil {
			err = &resumableError{cause: fmt.Errorf("the end frame names offset %d, the stream reached %d", end.Offset, reached)}
		}
		if ctx.Err() != nil {
			return End{}, ctx.Err()
		}
		// a name or certificate that never worked is a wrong setting, not a server that is away,
		// and so is a certificate that stays wrong
		over := session.doubt.Over(netfail.Unverified(err))
		if !resumable(err) || over || (!session.everOpened && f.options.Trust.Unhealable(err)) {
			return End{}, err
		}
		progressed := life.delivered || life.held(f.options.MaximumBackoff, f.options.IdleTimeout, err)
		offset = reached
		failure := life.failure(started, progressed, err)
		failure.Cut = cut
		if err := session.retry(ctx, failure); err != nil {
			return End{}, givenUp(runID, offset, err)
		}
	}
}

// givenUp names the run and the offset in the error of a follow that has no further attempt;
// a ctx that ended stays as it is.
func givenUp(runID string, offset int64, err error) error {
	var spent *patience.SpentError
	if !errors.As(err, &spent) {
		return err
	}
	return fmt.Errorf("follow run %s: %w at offset %d: %w", runID, spent, offset, spent.Cause)
}

// session is what a follow knows across its connections.
type session struct {
	budget     *patience.Budget
	patience   time.Duration
	events     Events
	everOpened bool // a connection of this follow has opened
	lost       bool // the server gave no answer, and no connection opened since
	ponged     bool // a ping of this follow was answered: the way carries both
	doubt      *netfail.Doubt
}

func (s *session) opened(offset int64, attempt int) {
	s.events.opened(offset, attempt, s.lost)
	s.everOpened, s.lost = true, false
}

// retry waits for the connection after failure, or answers why there is none; it says once that
// the server is lost.
func (s *session) retry(ctx context.Context, failure patience.Failure) error {
	if failure.Unanswered && !s.lost {
		s.lost = true
		if s.events.Lost != nil {
			s.events.Lost(failure.Cause, s.doubt.Patience(netfail.Unverified(failure.Cause), s.patience))
		}
	}
	wait, err := s.budget.Next(failure)
	if err != nil {
		return err
	}
	return s.budget.Await(ctx, wait)
}

// life is what a connection heard from the server.
type life struct {
	ponged *bool // the follow's: a pong was seen
	// silentUntil is how long the connection may stay without any sign of life; zero: only the
	// idle deadline bounds it.
	silentUntil time.Time
	opened      time.Time // zero: the connection never opened
	heard       time.Time // the last frame, ping or pong; zero: none
	delivered   bool      // bytes of the log were written, wherever in it they stand
}

// failure is the failed connection, tried at started, as the budget takes it.
func (l life) failure(started time.Time, progressed bool, err error) patience.Failure {
	since := started
	switch {
	case l.opened.IsZero():
	case !silent(err):
		since = time.Now() // the connection lived until now
	case !l.heard.IsZero():
		since = l.heard // given up as silent: nothing was heard since
	default:
		since = l.opened
	}
	return patience.Failure{Since: since, Unanswered: noAnswer(err), Progressed: progressed, RetryAfter: retryAfter(err), Cause: err}
}

// held says whether the connection lasted long enough to count as progress, so that a quiet
// run's connections do not add up: it stayed open for atLeast. One given up as silent did not
// hold, unless the server was heard on it for longer than the idle timeout: it answered the
// follower's pings, and the silence that ended it began after that.
func (l life) held(atLeast, idleTimeout time.Duration, err error) bool {
	switch {
	case l.opened.IsZero():
		return false
	case silent(err):
		return l.heard.Sub(l.opened) > idleTimeout
	default:
		return time.Since(l.opened) >= atLeast
	}
}

// silent says whether a connection ended at a read deadline.
func silent(err error) bool {
	var timeout net.Error
	return errors.As(err, &timeout) && timeout.Timeout()
}

// connect dials the followed log's stream at offset, within ctx; opened runs once the handshake
// succeeded.
func (f *Follower) connect(ctx context.Context, followed *target, offset int64, opened func()) func() (*websocket.Conn, error) {
	return func() (*websocket.Conn, error) {
		connection, err := f.dial(ctx, followed, offset)
		if err == nil {
			opened()
		}
		return connection, err
	}
}

func (e Events) opened(offset int64, attempt int, afterLoss bool) {
	switch {
	case afterLoss && e.Back != nil:
		e.Back(offset, attempt)
	case e.Connected != nil:
		e.Connected(offset, attempt)
	}
}

// unansweredError is a connection the server did not answer: none was made, or a proxy answered
// that no server is there.
type unansweredError struct{ cause error }

func (e *unansweredError) Error() string { return e.cause.Error() }
func (e *unansweredError) Unwrap() error { return e.cause }

func noAnswer(err error) bool {
	var unanswered *unansweredError
	return errors.As(err, &unanswered)
}

// resumableError is a connection that failed in a way a new connection may not.
type resumableError struct{ cause error }

func (e *resumableError) Error() string { return e.cause.Error() }
func (e *resumableError) Unwrap() error { return e.cause }

func resumable(err error) bool {
	var resumableFailure *resumableError
	return errors.As(err, &resumableFailure)
}

// stream reads one connection, which connect dials: the bytes of followed from offset until the
// end frame or a failure; life records when it opened and what was heard. It answers the offset
// reached either way.
func (f *Follower) stream(ctx context.Context, followed *target, connect func() (*websocket.Conn, error), offset int64, life *life) (int64, End, error) {
	connection, err := connect()
	if err != nil {
		return offset, End{}, err
	}
	life.opened = time.Now()
	defer func() { _ = connection.Close() }() // the stream is read-only; a close error says nothing
	stopClosing := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stopClosing()

	reader := &frameReader{connection: connection, idleTimeout: f.options.IdleTimeout, life: life}
	reader.prepare()
	defer reader.askForLife()()
	defer reader.sendPongs()()
	for {
		received, written, err := reader.next(followed.output)
		offset += written
		life.delivered = life.delivered || written > 0
		switch {
		case err != nil:
			return offset, End{}, err
		case received == nil:
		case received.Type == frameTypeEnd:
			return offset, received.End, nil
		default:
			offset, err = followed.opened(*received, offset)
			if err != nil {
				return offset, End{}, err
			}
			reader.hear() // the line it may have written took time of the output's, not of the server's
		}
	}
}

// target is the log one Follow reads over its connections, and where it writes it.
type target struct {
	run  string
	unit Unit
	// generation is the log's as the last connection's opening frame named it, nil before one.
	generation *int64
	output     io.Writer
}

// opened keeps what the opening frame names, so that the next connection asks for the same log,
// and answers the offset the stream goes on at: 0 for a log that began anew.
func (t *target) opened(received frame, offset int64) (int64, error) {
	if received.Attempt > 0 {
		t.unit.Attempt = received.Attempt
	}
	t.generation = received.Generation
	if !received.Restarted {
		return offset, nil
	}
	what := "unit"
	if t.unit.Build {
		what = "build"
	}
	if _, err := fmt.Fprintf(t.output, restartedLine, what); err != nil {
		return offset, fmt.Errorf("write the log: %w", err)
	}
	return 0, nil
}

// dial connects to the followed log from offset. A unit's newest attempt is resolved by the first
// connection and held in followed, so a later one resumes the same log at the same offset.
func (f *Follower) dial(ctx context.Context, followed *target, offset int64) (*websocket.Conn, error) {
	runID, unit := followed.run, &followed.unit
	query := url.Values{"offset": {strconv.FormatInt(offset, 10)}}
	route := unit.route(query)
	if followed.generation != nil {
		query.Set("generation", strconv.FormatInt(*followed.generation, 10))
	}
	address := f.base.JoinPath("api", "v1", "runs", runID, route)
	address.RawQuery = query.Encode()
	header := http.Header{"Authorization": {"Bearer " + f.options.APIKey}}
	if f.options.UserAgent != "" {
		header.Set("User-Agent", f.options.UserAgent)
	}
	connection, response, err := f.dialAbortable(ctx, address.String(), header)
	if response != nil && response.Body != nil {
		_ = response.Body.Close() // the handshake's body is not read
	}
	if response != nil && f.base.Scheme == "wss" {
		f.options.Trust.Verified() // an answer, whatever it says, came over a verified connection
	}
	if err == nil {
		return connection, nil
	}
	if response != nil && response.StatusCode == http.StatusNotFound && route != "log" && response.Header.Get(logKindHeader) == "" {
		return nil, fmt.Errorf("log stream of run %s: %w: %w", runID, ErrOlderServer, ErrRefused)
	}
	if response != nil && refusedStatus(response.StatusCode) {
		return nil, fmt.Errorf("log stream of run %s: HTTP %d: %w", runID, response.StatusCode, ErrRefused)
	}
	failure := fmt.Errorf("connect to the log stream of run %s: %w", runID, err)
	if response == nil {
		return nil, &resumableError{cause: &unansweredError{cause: failure}}
	}
	if noServerStatus(response.StatusCode) {
		failure = &unansweredError{cause: failure}
	}
	if after, _ := retryafter.Of(response.Header); after > 0 {
		failure = &retryAfterError{cause: failure, after: after}
	}
	return nil, &resumableError{cause: failure}
}

// dialAbortable is the dialer's DialContext with a handshake that ends with ctx: the dialer
// itself only takes ctx's deadline, a cancellation would wait for the handshake's timeout.
func (f *Follower) dialAbortable(ctx context.Context, address string, header http.Header) (*websocket.Conn, *http.Response, error) {
	dialer := *f.dialer
	stop := func() bool { return false }
	dialer.NetDialContext = func(dialContext context.Context, network, host string) (net.Conn, error) {
		connection, err := serverconn.Raced(serverconn.Dialer(0))(dialContext, network, host)
		if err == nil {
			stop = context.AfterFunc(ctx, func() { _ = connection.Close() })
		}
		return connection, err
	}
	defer func() { stop() }()
	return dialer.DialContext(ctx, address, header)
}

// retryAfterError is an answer that asks for a wait before the next attempt (RES-003).
type retryAfterError struct {
	cause error
	after time.Duration
}

func (e *retryAfterError) Error() string { return e.cause.Error() }
func (e *retryAfterError) Unwrap() error { return e.cause }

func retryAfter(err error) time.Duration {
	var asked *retryAfterError
	if errors.As(err, &asked) {
		return asked.after
	}
	return 0
}

// noServerStatus is a proxy's answer for a server that is not there.
func noServerStatus(status int) bool {
	return status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
}

// refusedStatus is a handshake answer that a retry would get again (RES-002).
func refusedStatus(status int) bool {
	return status >= 400 && status < 500 && status != http.StatusTooManyRequests
}

// wire is what a frameReader needs of its connection (*websocket.Conn).
type wire interface {
	SetReadDeadline(deadline time.Time) error
	SetPingHandler(handle func(data string) error)
	SetPongHandler(handle func(data string) error)
	WriteControl(messageType int, data []byte, deadline time.Time) error
	NextReader() (messageType int, message io.Reader, err error)
}

// frameReader reads the frames of one connection. Every sign of life pushes the read deadline
// out by the idle timeout and the next ping by a third of it: deadlines, not a poll (B1).
type frameReader struct {
	connection  wire
	idleTimeout time.Duration
	life        *life
	asking      *time.Timer // the next ping, put off by what is heard
	// askBy is the next ping's moment at the latest until a pong is seen, in Unix nanoseconds:
	// the ping's goroutine moves it on, the reader's reads it.
	askBy atomic.Int64
}

// prepare sets the first read deadline and takes pongs as signs of life.
func (r *frameReader) prepare() {
	r.extendDeadline()
	r.connection.SetPongHandler(func(string) error {
		*r.life.ponged = true
		r.hear()
		return nil
	})
	r.connection.SetPingHandler(func(data string) error {
		r.hear()
		err := r.connection.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(pongTimeout))
		if errors.Is(err, websocket.ErrCloseSent) {
			return nil
		}
		return err
	})
}

func (r *frameReader) extendDeadline() {
	allowed := r.idleTimeout
	if !*r.life.ponged {
		allowed *= unprovenFactor
	}
	deadline := time.Now().Add(allowed)
	if r.life.heard.IsZero() && !r.life.silentUntil.IsZero() && r.life.silentUntil.Before(deadline) {
		deadline = r.life.silentUntil
	}
	_ = r.connection.SetReadDeadline(deadline) // fails only on a closed connection, which the next read reports
}

// askForLife pings a server that has been silent for a third of the idle timeout: its own pings
// come every 30 s only, and a dead or frozen one sends nothing at all. A healthy server answers
// at once. Until a pong is seen it is also asked every such third, whatever is heard: a log that
// is never quiet that long would be asked no other time, a pong can be lost, and without one the
// connection is not bound to the idle timeout. Not as it opens: a server done with a short log closes without waiting
// for the reader, and a ping that reaches it then resets the connection, the log's end with it.
// A connection bounded by the patience that has not been heard from is asked halfway through what
// is left at the latest. The returned function stops the schedule.
func (r *frameReader) askForLife() (stop func()) {
	r.askBy.Store(time.Now().Add(r.quietBeforeAsking()).UnixNano())
	wait := r.quietBeforeAsking()
	if !r.life.silentUntil.IsZero() {
		wait = min(wait, time.Until(r.life.silentUntil)/2)
	}
	r.asking = time.AfterFunc(wait, func() {
		r.askBy.Store(time.Now().Add(r.quietBeforeAsking()).UnixNano())
		_ = r.connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(pongTimeout)) // a failed write shows in the next read
	})
	return func() { r.asking.Stop() }
}

func (r *frameReader) quietBeforeAsking() time.Duration { return r.idleTimeout / 3 }

// untilAsking is the time to the next ping after a sign of life.
func (r *frameReader) untilAsking() time.Duration {
	if *r.life.ponged {
		return r.quietBeforeAsking()
	}
	return min(r.quietBeforeAsking(), time.Until(time.Unix(0, r.askBy.Load())))
}

// sendPongs sends the server pongs of the follower's own, on one schedule for as long as the
// connection is followed, until the returned function is called. While the output blocks, one long
// write or many short ones in a row, no ping of the server is read and so none answered, and the
// server gives up a client it has no pong from.
func (r *frameReader) sendPongs() (stop func()) {
	done := make(chan struct{})
	every := time.NewTicker(r.quietBeforeAsking())
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the pongs
		for {
			select {
			case <-done:
				return
			case <-every.C:
				_ = r.connection.WriteControl(websocket.PongMessage, nil, time.Now().Add(pongTimeout)) // a failed write shows in the next read
			}
		}
	}()
	return func() {
		every.Stop()
		close(done)
	}
}

// hear takes a sign of life of the server.
func (r *frameReader) hear() {
	r.life.heard = time.Now()
	r.asking.Reset(r.untilAsking())
	r.extendDeadline()
}

// next copies the next binary frame to output as it arrives, however large (a replay of the
// whole log is one frame, B71), and answers how many bytes it wrote; or it answers the end or
// the opening frame. Unknown text frame types are skipped, so the server may add some; a text frame that is
// no JSON is a protocol error, which no new connection mends.
func (r *frameReader) next(output io.Writer) (*frame, int64, error) {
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
		r.hear()
		switch messageType {
		case websocket.BinaryMessage:
			written, err := r.copyFrame(output, message)
			return nil, written, err
		case websocket.TextMessage:
			received, err := r.readTextFrame(message)
			if err != nil || received != nil {
				return received, 0, err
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
			r.asking.Stop() // a stopped terminal or a full pipe is no silence of the server
			_, err := output.Write(buffer[:read])
			if err != nil {
				return written, fmt.Errorf("write the log: %w", err)
			}
			written += int64(read)
			r.hear()
		}
		if errors.Is(readError, io.EOF) {
			return written, nil
		}
		if readError != nil {
			return written, &resumableError{cause: fmt.Errorf("read the log stream: %w", readError)}
		}
	}
}

func (r *frameReader) readTextFrame(message io.Reader) (*frame, error) {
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
	if received.Type != frameTypeEnd && received.Type != frameTypeOpened {
		return nil, nil //nolint:nilnil // an unknown frame type: nothing, the caller reads on
	}
	return &received, nil
}
