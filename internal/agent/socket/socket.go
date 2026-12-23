// Package socket is the agent's side of the agents' socket (design B82, B85): it dials the
// server's socket with the agent's key and the version's subprotocol, says hello first and waits
// for the welcome, keeps the connection alive with pings, and dials again after any loss with
// backoff, at least every second while the agent holds a running run. It keeps the self-fence's
// clock: once the last frame from the leader is older than its bound, the agent stops its running
// sandboxes (B85).
package socket

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/retryafter"
	"github.com/govengers/builder/internal/serverconn"
)

// Rhythm is the timing of the socket (B82, B85); a zero field takes its default. Tests shorten it.
type Rhythm struct {
	// PingInterval is the time between the agent's pings, IdleTimeout how long a connection may
	// carry no frame from the server before the agent ends it (RT-005).
	PingInterval, IdleTimeout time.Duration
	// WelcomeTimeout bounds the wait for the welcome after the hello: a dial without one is
	// abandoned and the next starts at once.
	WelcomeTimeout time.Duration
	// BackoffFirst and BackoffCap bound the wait between dials; HoldingCap bounds it while the
	// agent holds a running run.
	BackoffFirst, BackoffCap, HoldingCap time.Duration
	// FenceAfter is the self-fence's bound: the age of the last frame from the leader at which the
	// agent stops its running sandboxes. A welcome that names fenceSeconds replaces it until the
	// next welcome.
	FenceAfter time.Duration
	// StandbyCap bounds the wait between dials once a welcome named fenceSeconds: its leader has
	// standbys, whose takeover an idle agent must not sleep through.
	StandbyCap time.Duration
	// CloseTimeout bounds the stop's close handshake: how long the agent waits for the leader's
	// close after its own before it ends the connection anyway (B86, B89).
	CloseTimeout time.Duration
}

// The defaults of Rhythm (B82, B85).
const (
	defaultPingInterval   = 5 * time.Second
	defaultIdleTimeout    = 15 * time.Second
	defaultWelcomeTimeout = 2 * time.Second
	defaultBackoffFirst   = 500 * time.Millisecond
	defaultBackoffCap     = 30 * time.Second
	defaultHoldingCap     = time.Second
	defaultFenceAfter     = 45 * time.Second
	defaultCloseTimeout   = 10 * time.Second
	defaultStandbyCap     = 5 * time.Second
	// writeTimeout bounds one write of a frame.
	writeTimeout = 10 * time.Second
)

func (r Rhythm) withDefaults() Rhythm {
	return Rhythm{
		PingInterval: or(r.PingInterval, defaultPingInterval), IdleTimeout: or(r.IdleTimeout, defaultIdleTimeout),
		WelcomeTimeout: or(r.WelcomeTimeout, defaultWelcomeTimeout), BackoffFirst: or(r.BackoffFirst, defaultBackoffFirst),
		BackoffCap: or(r.BackoffCap, defaultBackoffCap), HoldingCap: or(r.HoldingCap, defaultHoldingCap),
		FenceAfter: or(r.FenceAfter, defaultFenceAfter), CloseTimeout: or(r.CloseTimeout, defaultCloseTimeout),
		StandbyCap: or(r.StandbyCap, defaultStandbyCap),
	}
}

func or(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}

// Options are the socket's dependencies; every field is required but Frame, Holding and Rhythm.
// ServerURL is the server's base URL (BUILDER_URL), Key the agent's key (BUILDER_AGENT_KEY).
// Hello builds the hello of each connection from the agent's state then (B86). Welcomed is told
// each welcome before the connection delivers, Frame every later text frame of it (E4 decodes
// them; an error, a malformed frame, closes the connection with 1007), Holding whether the agent
// holds a running run, Fence that the self-fence's bound passed; none may block.
type Options struct {
	ServerURL string
	Key       string
	Hello     func() protocol.Hello
	Welcomed  func(welcome protocol.Welcome)
	Frame     func(frameType string, data []byte) error
	// Delivering, optional, is told once a welcomed connection delivers, before its first frame
	// is read: the agent sends what the leader must hear again (B84, B86).
	Delivering func()
	Holding    func() bool
	Fence      func()
	Emitter    wideevent.Emitter
	Registerer prometheus.Registerer
	Namespace  string
	Rhythm     Rhythm
	// Wait, optional, waits between two dials, or until ctx ends: a timer when nil. A test reads
	// the chosen waits here instead of timing the dials.
	Wait func(ctx context.Context, wait time.Duration) error
}

// Socket is the agent's connection to the leading server, dialled again after every loss.
type Socket struct {
	// versionSaid is when a refusal for another protocol version was last said; only Run's
	// goroutine reads and writes it.
	versionSaid time.Time
	url         string
	header      http.Header
	hello       func() protocol.Hello
	welcomed    func(welcome protocol.Welcome)
	frame       func(frameType string, data []byte) error
	delivering  func()
	holding     func() bool
	wait        func(ctx context.Context, wait time.Duration) error
	emitter     wideevent.Emitter
	rhythm      Rhythm
	fence       *fenceClock
	// standbys says that the last welcome named fenceSeconds; only Run's goroutine reads and
	// writes it.
	standbys bool

	reconnects prometheus.Counter

	mutex   sync.Mutex
	current *connection // the connection that delivers, nil without one
	// stopped says the agent's stop closed the connection (Stop): Run dials no more.
	stopped atomic.Bool

	greeted     chan struct{} // closed once the first hello was written
	greetedOnce sync.Once
}

// New checks the options.
func New(options *Options) (*Socket, error) {
	if options == nil || options.ServerURL == "" || options.Key == "" || options.Hello == nil || options.Welcomed == nil ||
		options.Fence == nil || options.Emitter == nil || options.Registerer == nil {
		return nil, errors.New("socket: the ServerURL, the Key, Hello, Welcomed, Fence, the Emitter and the Registerer are required")
	}
	url, err := URL(options.ServerURL)
	if err != nil {
		return nil, err
	}
	reconnects := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: options.Namespace, Subsystem: "agent", Name: "socket_reconnects_total",
		Help: "Dials of the agents' socket after a connection of the agent ended or a dial failed (design B82).",
	})
	if err := options.Registerer.Register(reconnects); err != nil {
		return nil, fmt.Errorf("socket: register metrics: %w", err)
	}
	header := http.Header{}
	header.Set("Authorization", "Bearer "+options.Key)
	rhythm := options.Rhythm.withDefaults()
	wait := options.Wait
	if wait == nil {
		wait = sleep
	}
	return &Socket{
		url: url, header: header, hello: options.Hello, welcomed: options.Welcomed, frame: options.Frame, delivering: options.Delivering, holding: options.Holding, wait: wait,
		emitter: options.Emitter, rhythm: rhythm, fence: newFenceClock(rhythm.FenceAfter, options.Fence), reconnects: reconnects,
		greeted: make(chan struct{}),
	}, nil
}

// URL is the socket's URL behind the server's base URL (BUILDER_URL): ws for http, wss for https;
// an error for anything but an absolute http or https URL with a host, without credentials, a
// query or a fragment.
func URL(serverURL string) (string, error) {
	parsed, err := url.Parse(serverURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Hostname() == "" || parsed.User != nil ||
		parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("socket: BUILDER_URL %q is no absolute http or https URL with a host", serverURL)
	}
	parsed.Scheme = map[string]string{"http": "ws", "https": "wss"}[parsed.Scheme]
	// The escaped path, so an escaped base (/team%2Fbuild) keeps its encoding.
	escaped := strings.TrimSuffix(parsed.EscapedPath(), "/") + protocol.Route
	unescaped, err := url.PathUnescape(escaped)
	if err != nil {
		return "", fmt.Errorf("socket: BUILDER_URL %q: %w", serverURL, err)
	}
	parsed.Path, parsed.RawPath = unescaped, escaped
	return parsed.String(), nil
}

// Greeted is closed once the agent's first hello went out on a connection: the gate behind which
// the agent may clean up what it holds (B86: hello before any cleanup).
func (s *Socket) Greeted() <-chan struct{} { return s.greeted }

// Connected says whether a connection delivers: the agent's readiness of its socket (B101).
func (s *Socket) Connected() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.current != nil
}

// ErrNotConnected is a frame the agent cannot send: no connection delivers now.
var ErrNotConnected = errors.New("no connection to the server")

// ErrOtherGeneration is a frame built for a generation other than the one the delivering
// connection was welcomed with: it never reaches that connection (B84's seenSeq counts per
// generation).
var ErrOtherGeneration = errors.New("the frame belongs to another generation")

// Send writes frame on the connection that delivers, only if its welcome named generation.
func (s *Socket) Send(generation int64, frame any) error {
	s.mutex.Lock()
	current := s.current
	s.mutex.Unlock()
	if current == nil {
		return ErrNotConnected
	}
	if current.generation != generation {
		return ErrOtherGeneration
	}
	return current.write(frame)
}

// SendBinary writes data as a binary frame, a run's log bytes (B89), on the connection that
// delivers, only if its welcome named generation, as Send does and under the same write lock. Its
// order against the text frames Send writes is not kept: the leader's log gate waits for the
// length `finished` names, not for the order (B89).
func (s *Socket) SendBinary(generation int64, data []byte) error {
	s.mutex.Lock()
	current := s.current
	s.mutex.Unlock()
	if current == nil {
		return ErrNotConnected
	}
	if current.generation != generation {
		return ErrOtherGeneration
	}
	return current.writeBinary(data, time.Now().Add(writeTimeout))
}

// Run dials and serves connections until ctx ends; the self-fence's clock runs from the start,
// so an agent that never reaches a leader fences too.
func (s *Socket) Run(ctx context.Context) error {
	s.fence.start()
	defer s.fence.stop()
	wait := s.rhythm.BackoffFirst
	for dials := 0; ; dials++ {
		if dials > 0 {
			s.reconnects.Inc()
		}
		dialled := time.Now()
		ended := s.connect(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if s.stopped.Load() {
			return nil // the stop closed the connection: no dial follows
		}
		if errors.Is(ended.err, errNoWelcome) {
			continue // the next dial starts at once (B82)
		}
		// A welcomed connection resets the backoff, unless another connection of the key replaced
		// it: two agents on one key settle at the cap instead of replacing each other at once.
		if ended.welcomed && ended.code != protocol.CloseReplaced {
			wait = s.rhythm.BackoffFirst
		}
		// A rate limit's wait is heeded under the same caps, and counts from its answer: what its
		// dial took is not off it, so a slow answer is never followed by a dial at once (B164).
		var spent time.Duration // of the standby cap, by a dial that got no welcome or was replaced
		if (!ended.welcomed || ended.code == protocol.CloseReplaced) && ended.after == 0 {
			spent = time.Since(dialled)
		}
		if err := s.pause(ctx, max(wait, ended.after), healable(ended.code), spent); err != nil {
			return err
		}
		wait = min(2*wait, s.rhythm.BackoffCap)
	}
}

// healable says whether a leader's return can heal a loss that ended with code: not a refused key
// (4401), which waits for an admin, nor another version (4409), which waits for an upgrade, nor a
// server that executes the runs itself (4410), which waits for its host's switch, nor
// another connection of the key that replaced this one (4000), whatever the agent holds. Each is
// dialled again at the backoff, without the holding cap.
func healable(code int) bool {
	return code != protocol.CloseUnauthorized && code != protocol.CloseVersion && code != protocol.CloseServerExecutes && code != protocol.CloseReplaced
}

// pause waits before the next dial for nextWait's time (B82).
func (s *Socket) pause(ctx context.Context, wait time.Duration, healable bool, spent time.Duration) error {
	wait = s.rhythm.nextWait(wait, rand.N(wait/5+1), healable, s.holding != nil && s.holding()) //nolint:gosec // G404: jitter needs no cryptographic randomness
	// After every refusal too: a standby's "not the leader" must not keep the agent away.
	if s.standbys {
		wait = min(wait, max(s.rhythm.StandbyCap-spent, 0)) // from one dial's start to the next's
	}
	return s.wait(ctx, wait)
}

// sleep waits wait, or until ctx ends.
func sleep(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// nextWait is the wait before the next dial (B82): the backoff wait with jitter (up to a fifth of
// it, drawn by the caller), then at most BackoffCap, and at most HoldingCap while the agent holds a
// running run and a leader's return can heal the loss.
func (r Rhythm) nextWait(wait, jitter time.Duration, healable, holding bool) time.Duration {
	wait = min(wait+jitter, r.BackoffCap)
	if healable && holding {
		wait = min(wait, r.HoldingCap)
	}
	return wait
}

// errNoWelcome is a dial that got no welcome in time.
var errNoWelcome = errors.New("no welcome in time")

// ending is how one dial ended: whether the leader welcomed it, the close code of its end (0
// without one) and why.
type ending struct {
	welcomed bool
	code     int
	err      error
	// after is the wait a rate limit's Retry-After asked for at the handshake (B164), 0 without one.
	after time.Duration
}

// connect dials once, says hello, and serves the connection until it ends. The dial has one
// deadline, WelcomeTimeout from its start, through the handshake, the hello and the welcome (B82).
func (s *Socket) connect(ctx context.Context) ending {
	we := wideevent.Begin(s.emitter, "agent.connection")
	ended := s.dialAndServe(ctx, we)
	var closed *websocket.CloseError
	if errors.As(ended.err, &closed) {
		ended.code = closed.Code
		we.Int("agent.close_code", closed.Code)
	}
	if errors.Is(ended.err, errStopped) && !leadersClose(ended.err) {
		// The stop's close went unanswered: the leader may lack what it had not read (B89).
		we.Bool("agent.close_unanswered", true).Bool("degraded", true)
	}
	switch {
	case ended.welcomed:
		we.Err("agent.connection_end", ended.err).Success()
	default:
		we.Failure(ended.err)
	}
	if s.sayRefusal(ended.code, time.Now()) {
		we.Emit()
	}
	return ended
}

// versionSayInterval is how often a refusal for another protocol version is said: the agent dials
// on at its backoff's cap, as a server's upgrade heals it (B130), but one line a minute tells it.
const versionSayInterval = time.Minute

// sayRefusal says whether a connection that ended with code goes on a wide event: every one but a
// refusal for another version or by a server that executes itself, which only once per
// versionSayInterval.
func (s *Socket) sayRefusal(code int, now time.Time) bool {
	if code != protocol.CloseVersion && code != protocol.CloseServerExecutes {
		return true
	}
	if !s.versionSaid.IsZero() && now.Sub(s.versionSaid) < versionSayInterval {
		return false
	}
	s.versionSaid = now
	return true
}

// dialAndServe is connect's work.
func (s *Socket) dialAndServe(ctx context.Context, we *wideevent.Event) ending {
	deadline := time.Now().Add(s.rhythm.WelcomeTimeout)
	dialing, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	// A stop closes the connection from its dial on, its handshake included, until the welcome;
	// then serve's own stop closes it with 1001.
	var unwatch func() bool
	defer func() {
		if unwatch != nil {
			unwatch()
		}
	}()
	dialer := websocket.Dialer{Subprotocols: []string{protocol.Subprotocol}, NetDialContext: func(dialContext context.Context, network, address string) (net.Conn, error) {
		raw, err := serverconn.KeepaliveDialer(0).DialContext(dialContext, network, address)
		if err == nil {
			unwatch = context.AfterFunc(ctx, func() { _ = raw.Close() })
		}
		return raw, err
	}}
	conn, response, err := dialer.DialContext(dialing, s.url, s.header)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		return noConnection(ctx, response, err, deadline)
	}
	defer func() { _ = conn.Close() }()
	current := &connection{conn: conn, deadline: deadline, ended: make(chan struct{})}
	s.listen(current)
	welcome, err := s.greet(current, deadline)
	if err != nil {
		return ending{err: err}
	}
	if unwatch != nil && !unwatch() { // a stop came meanwhile and closed the connection
		return ending{err: ctx.Err()}
	}
	unwatch = nil // serve closes it with 1001 at a stop
	we.Int64("agent.generation", welcome.Generation).Int64("agent.epoch", welcome.Epoch)
	// The agent sees the welcome before anything of its own goes out on the connection: no frame
	// built for the old generation reaches the new one.
	s.welcomed(*welcome)
	current.generation = welcome.Generation
	s.mutex.Lock()
	s.current = current
	s.mutex.Unlock()
	current.delivering.Store(true)
	if s.delivering != nil {
		s.delivering()
	}
	err = s.serve(ctx, current)
	s.mutex.Lock()
	s.current = nil
	s.mutex.Unlock()
	current.end(we)
	return ending{welcomed: true, err: err}
}

// noConnection is how a dial that failed with err ended.
func noConnection(ctx context.Context, response *http.Response, err error, deadline time.Time) ending {
	if ctx.Err() != nil {
		return ending{err: err}
	}
	// A rate limit that arrived is heeded, however late its answer ended.
	if after := askedWait(response); after > 0 {
		return ending{err: err, after: after}
	}
	if isTimeout(err) || errors.Is(err, context.DeadlineExceeded) || !time.Now().Before(deadline) {
		return ending{err: fmt.Errorf("%w: the handshake: %w", errNoWelcome, err)}
	}
	return ending{err: err}
}

// askedWait is the wait a rate limit (429) asks for at a handshake, 0 for none.
func askedWait(response *http.Response) time.Duration {
	if response == nil || response.StatusCode != http.StatusTooManyRequests {
		return 0
	}
	after, _ := retryafter.Of(response.Header)
	return after
}

// refuseAnotherVersion closes a connection whose server chose another subprotocol with 4409, before
// the hello, as the leader refuses an agent of another version (B130); the error carries the code.
func refuseAnotherVersion(conn *websocket.Conn, deadline time.Time) error {
	if conn.Subprotocol() == protocol.Subprotocol {
		return nil
	}
	refusal := &websocket.CloseError{Code: protocol.CloseVersion, Text: "the agent speaks " + protocol.Subprotocol}
	_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(refusal.Code, refusal.Text), deadline)
	return fmt.Errorf("the server speaks %q: %w", conn.Subprotocol(), refusal)
}

// listen installs the connection's ping and pong handlers before its greeting. Before the welcome
// a pong is written by the dial's deadline and nothing counts for the self-fence's clock (the
// server has not shown that it leads, B85); from the welcome on every frame feeds it and keeps the
// idle bound away (alive).
func (s *Socket) listen(current *connection) {
	conn := current.conn
	conn.SetPongHandler(func(string) error { return s.alive(current) })
	conn.SetPingHandler(func(data string) error {
		if current.closing.Load() {
			return nil // the agent's close went out: nothing more is written, and the read goes on to the leader's close
		}
		if err := s.alive(current); err != nil {
			return err
		}
		// The stop's close can go out between the check above and this write (closeAtStop runs on
		// another goroutine): gorilla then answers ErrCloseSent, which is the same "nothing more is
		// written" and must not end the read before the leader's close. Gorilla's own default ping
		// handler never lets a pong's write error end the read either; keep this case.
		err := conn.WriteControl(websocket.PongMessage, []byte(data), current.controlDeadline())
		if errors.Is(err, websocket.ErrCloseSent) {
			return nil
		}
		return err
	})
}

// alive notes a frame from the server on a delivering connection: the self-fence's clock and a
// fresh idle bound. Before the welcome the dial's deadline stays and the clock runs on.
func (s *Socket) alive(current *connection) error {
	if !current.delivering.Load() || current.closing.Load() {
		return nil // nothing counts once the agent's close went out: the close's own deadline holds
	}
	s.fence.frame()
	if err := current.conn.SetReadDeadline(time.Now().Add(s.rhythm.IdleTimeout)); err != nil {
		return err
	}
	if current.closing.Load() { // the close came between the check and the set: its deadline stands
		return current.conn.SetReadDeadline(current.closeDeadline())
	}
	return nil
}

// greet sends the hello and reads the welcome by deadline, the dial's; a server of another version
// gets no hello.
func (s *Socket) greet(current *connection, deadline time.Time) (*protocol.Welcome, error) {
	if err := refuseAnotherVersion(current.conn, deadline); err != nil {
		return nil, err
	}
	if err := current.writeBy(s.hello(), deadline); err != nil {
		return nil, s.closeCause(current, deadline, noWelcomeIfLate(fmt.Errorf("hello: %w", err)))
	}
	s.greetedOnce.Do(func() { close(s.greeted) })
	if err := current.conn.SetReadDeadline(deadline); err != nil {
		return nil, err
	}
	kind, data, err := current.conn.ReadMessage()
	if err != nil {
		return nil, noWelcomeIfLate(fmt.Errorf("welcome: %w", err))
	}
	var welcome protocol.Welcome
	if kind != websocket.TextMessage {
		return nil, current.closeMalformed(errors.New("a binary frame before the welcome"))
	}
	if err := protocol.Decode(data, &welcome); err != nil {
		return nil, current.closeMalformed(err)
	}
	s.follow(&welcome)
	s.fence.frame() // a welcome shows a leader (B85); a rejected greeting shows none
	return &welcome, nil
}

// follow takes the bounds of the welcome's leader (B85): its fenceSeconds, else the agent's own.
func (s *Socket) follow(welcome *protocol.Welcome) {
	s.standbys = welcome.FenceSeconds > 0
	s.fence.bound(or(time.Duration(welcome.FenceSeconds)*time.Second, s.rhythm.FenceAfter))
}

// closeCause reads once more, by the dial's deadline, after a failed hello: a server that closed
// with a code (4401, 4409) answers it, so its refusal is told apart from a healable loss; else err.
func (s *Socket) closeCause(current *connection, deadline time.Time, err error) error {
	if current.conn.SetReadDeadline(deadline) != nil {
		return err
	}
	_, _, readError := current.conn.ReadMessage()
	var closed *websocket.CloseError
	if errors.As(readError, &closed) {
		return fmt.Errorf("%w: %w", err, closed)
	}
	return err
}

// noWelcomeIfLate is err as errNoWelcome when the dial's deadline passed.
func noWelcomeIfLate(err error) error {
	if isTimeout(err) {
		return fmt.Errorf("%w: %w", errNoWelcome, err)
	}
	return err
}

// serve reads the delivering connection's frames until it ends, pinging the server every
// PingInterval and ending a connection without a frame for IdleTimeout. A frame Frame finds
// malformed closes the connection with 1007 (B82).
func (s *Socket) serve(ctx context.Context, current *connection) error {
	conn := current.conn
	current.delivering.Store(true)
	if err := s.alive(current); err != nil {
		return err
	}
	done := make(chan struct{})
	defer close(done)
	go s.ping(ctx, current, done)
	for {
		kind, data, err := conn.ReadMessage()
		if err != nil {
			return current.readEnded(err)
		}
		if current.closing.Load() {
			continue // after the agent's close the leader's frames are read only to reach its close
		}
		if err := s.alive(current); err != nil {
			return err
		}
		if kind != websocket.TextMessage {
			continue // the server sends no binary frames
		}
		frameType, err := protocol.TypeOf(data)
		if err != nil {
			return current.closeMalformed(err)
		}
		if s.frame == nil {
			continue
		}
		if err := s.frame(frameType, data); err != nil {
			return current.closeMalformed(err)
		}
	}
}

// ping pings every PingInterval until done or ctx ends. At ctx's end, the agent's stop, it starts
// the close handshake (closeAtStop).
func (s *Socket) ping(ctx context.Context, current *connection, done <-chan struct{}) {
	conn := current.conn
	ticker := time.NewTicker(s.rhythm.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			s.closeAtStop(current, time.Now().Add(s.rhythm.CloseTimeout))
			return
		case <-ticker.C:
			if current.closing.Load() {
				continue // after the stop's close nothing is written; the close's own deadline bounds the wait
			}
			err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout))
			if errors.Is(err, websocket.ErrCloseSent) {
				continue // Stop's close went out after the check above: its own deadline bounds the wait
			}
			if err != nil {
				_ = conn.Close() // a write that fails ends the connection
				return
			}
		}
	}
}

// closeAtStop starts the close handshake at the agent's stop (B86, B89): it writes 1001 and leaves
// the connection open for serve to read on until the leader's close, within CloseTimeout. The
// leader answers a close only after it read every frame before it, so a run's last log bytes are
// the leader's once its close came. Closing the socket at once would not do: a socket closed while
// the leader's frames sit unread, or one the leader writes to after the close (its ping, a
// `settled`), answers with a reset, which on Linux discards whatever the leader had not read yet,
// a cancelled run's log tail among it. A close that cannot be written ends the connection at once.
func (s *Socket) closeAtStop(current *connection, deadline time.Time) {
	if current.closing.Load() {
		return // the stop's close went out already, with its own deadline
	}
	current.closeBy.Store(deadline.UnixNano()) // before closing: whoever sees closing finds its deadline
	if current.closing.Swap(true) {
		return
	}
	closing := websocket.FormatCloseMessage(websocket.CloseGoingAway, "the agent stops")
	err := current.conn.WriteControl(websocket.CloseMessage, closing, earlier(deadline, time.Now().Add(writeTimeout)))
	if err == nil {
		err = current.conn.SetReadDeadline(deadline)
	}
	if err != nil {
		_ = current.conn.Close() // ends the read
	}
}

// earlier is the earlier of two times.
func earlier(one, other time.Time) time.Time {
	if other.Before(one) {
		return other
	}
	return one
}

// leadersClose says whether err is the leader's close frame: gorilla reports a connection that
// ended without one as a close too, with 1006 (abnormal closure), which no peer sends.
func leadersClose(err error) bool {
	var closed *websocket.CloseError
	return errors.As(err, &closed) && closed.Code != websocket.CloseAbnormalClosure
}

// errStopped is the end of a connection the agent's stop closed.
var errStopped = errors.New("the agent stopped")

// The outcomes of Stop.
const (
	StopAnswered     = "answered"      // the leader answered the close: it read every frame before it
	StopTimedOut     = "timed out"     // the bound passed first: the connection ended without the answer
	StopEnded        = "ended"         // the connection ended otherwise first (a reset, an EOF): no answer
	StopNoConnection = "no connection" // nothing delivered: nothing to close
)

// Stop closes the delivering connection at the agent's stop and waits for its end, by ctx's
// deadline and at most CloseTimeout (B86's bound): it writes 1001 and reads on until the leader's
// close, so the frames written before it, a run's last log bytes among them, are the leader's
// (closeAtStop); then Run dials no more. It answers how the connection ended.
func (s *Socket) Stop(ctx context.Context) string {
	s.stopped.Store(true)
	s.mutex.Lock()
	current := s.current
	s.mutex.Unlock()
	if current == nil {
		return StopNoConnection
	}
	deadline := time.Now().Add(s.rhythm.CloseTimeout)
	if bound, ok := ctx.Deadline(); ok {
		deadline = earlier(deadline, bound)
	}
	s.closeAtStop(current, deadline)
	select {
	case <-current.ended:
	case <-ctx.Done():
		current.timedOut.Store(true) // the stop's bound: the read ends now
		_ = current.conn.Close()
		<-current.ended
	}
	switch {
	case current.answered.Load():
		return StopAnswered
	case current.timedOut.Load():
		return StopTimedOut
	}
	return StopEnded
}

// isTimeout says whether err is a read deadline that passed.
func isTimeout(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

// connection is one connection, its writes one at a time; delivering once it was welcomed, and
// bound by its dial's deadline until then.
type connection struct {
	conn       *websocket.Conn
	writing    sync.Mutex
	delivering atomic.Bool
	// closing says the agent's close went out at its stop: the read only waits for the leader's;
	// answered says the leader's close came; ended is closed once the connection's serve ended.
	closing  atomic.Bool
	answered atomic.Bool
	timedOut atomic.Bool // the close's wait ended by a deadline, the read's or the stop's
	ended    chan struct{}
	// closeBy is the close's read deadline, in Unix nanoseconds, stored before closing is set.
	closeBy    atomic.Int64
	deadline   time.Time
	generation int64 // the welcome's, set before the connection is published
}

// readEnded is the end of the connection's read with err. After the stop's close it notes how
// the wait ended, the leader's close or a deadline, and keeps the read's own error (its close code
// for connect's event) with errStopped.
func (c *connection) readEnded(err error) error {
	if !c.closing.Load() {
		return err
	}
	c.answered.Store(leadersClose(err))
	if isTimeout(err) {
		c.timedOut.Store(true)
	}
	return errors.Join(err, errStopped)
}

// end ends the connection's serve: a close that waited out its deadline says so on the
// connection's event, and the stop's wait (Stop) ends here.
func (c *connection) end(we *wideevent.Event) {
	if c.timedOut.Load() {
		we.Bool("agent.close_timed_out", true)
	}
	close(c.ended)
}

// closeDeadline is the read deadline of the stop's close.
func (c *connection) closeDeadline() time.Time { return time.Unix(0, c.closeBy.Load()) }

// controlDeadline bounds a control frame's write: the dial's deadline before the welcome,
// writeTimeout after it.
func (c *connection) controlDeadline() time.Time {
	if c.delivering.Load() {
		return time.Now().Add(writeTimeout)
	}
	return c.deadline
}

// write sends frame as a text frame within writeTimeout.
func (c *connection) write(frame any) error {
	return c.writeBy(frame, time.Now().Add(writeTimeout))
}

// writeBy sends frame as a text frame by deadline.
func (c *connection) writeBy(frame any, deadline time.Time) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	if err := c.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return c.conn.WriteJSON(frame)
}

// writeBinary sends data as a binary frame by deadline.
func (c *connection) writeBinary(data []byte, deadline time.Time) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	if err := c.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	return c.conn.WriteMessage(websocket.BinaryMessage, data)
}

// closeMalformed closes the connection with 1007 for a malformed frame (B82) and answers err; the
// close is written by the dial's deadline before the welcome.
func (c *connection) closeMalformed(err error) error {
	closing := websocket.FormatCloseMessage(websocket.CloseInvalidFramePayloadData, "a malformed frame")
	_ = c.conn.WriteControl(websocket.CloseMessage, closing, c.controlDeadline())
	return fmt.Errorf("%w: %w", protocol.ErrMalformed, err)
}
