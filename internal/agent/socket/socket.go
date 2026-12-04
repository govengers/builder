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
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/protocol"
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
	// agent stops its running sandboxes.
	FenceAfter time.Duration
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
	// handshakeTimeout bounds the WebSocket handshake of one dial.
	handshakeTimeout = 10 * time.Second
	// writeTimeout bounds one write of a frame.
	writeTimeout = 10 * time.Second
)

func (r Rhythm) withDefaults() Rhythm {
	return Rhythm{
		PingInterval: or(r.PingInterval, defaultPingInterval), IdleTimeout: or(r.IdleTimeout, defaultIdleTimeout),
		WelcomeTimeout: or(r.WelcomeTimeout, defaultWelcomeTimeout), BackoffFirst: or(r.BackoffFirst, defaultBackoffFirst),
		BackoffCap: or(r.BackoffCap, defaultBackoffCap), HoldingCap: or(r.HoldingCap, defaultHoldingCap),
		FenceAfter: or(r.FenceAfter, defaultFenceAfter),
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
// each welcome, Frame every later text frame of the connection that delivers (E4 decodes them),
// Holding whether the agent holds a running run, Fence that the self-fence's bound passed; none
// may block.
type Options struct {
	ServerURL  string
	Key        string
	Hello      func() protocol.Hello
	Welcomed   func(welcome protocol.Welcome)
	Frame      func(frameType string, data []byte)
	Holding    func() bool
	Fence      func()
	Emitter    wideevent.Emitter
	Registerer prometheus.Registerer
	Namespace  string
	Rhythm     Rhythm
}

// Socket is the agent's connection to the leading server, dialled again after every loss.
type Socket struct {
	url      string
	header   http.Header
	hello    func() protocol.Hello
	welcomed func(welcome protocol.Welcome)
	frame    func(frameType string, data []byte)
	holding  func() bool
	emitter  wideevent.Emitter
	rhythm   Rhythm
	fence    *fenceClock

	reconnects prometheus.Counter

	mutex   sync.Mutex
	current *connection // the connection that delivers, nil without one
}

// New checks the options.
func New(options *Options) (*Socket, error) {
	if options == nil || options.ServerURL == "" || options.Key == "" || options.Hello == nil || options.Welcomed == nil ||
		options.Fence == nil || options.Emitter == nil || options.Registerer == nil {
		return nil, errors.New("socket: the ServerURL, the Key, Hello, Welcomed, Fence, the Emitter and the Registerer are required")
	}
	url, err := socketURL(options.ServerURL)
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
	return &Socket{
		url: url, header: header, hello: options.Hello, welcomed: options.Welcomed, frame: options.Frame, holding: options.Holding,
		emitter: options.Emitter, rhythm: rhythm, fence: newFenceClock(rhythm.FenceAfter, options.Fence), reconnects: reconnects,
	}, nil
}

// socketURL is the socket's URL behind the server's base URL: ws for http, wss for https.
func socketURL(serverURL string) (string, error) {
	base := strings.TrimSuffix(serverURL, "/")
	switch {
	case strings.HasPrefix(base, "https://"):
		return "wss://" + strings.TrimPrefix(base, "https://") + protocol.Route, nil
	case strings.HasPrefix(base, "http://"):
		return "ws://" + strings.TrimPrefix(base, "http://") + protocol.Route, nil
	default:
		return "", fmt.Errorf("socket: BUILDER_URL %q is no http or https URL", serverURL)
	}
}

// Connected says whether a connection delivers: the agent's readiness of its socket (B101).
func (s *Socket) Connected() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.current != nil
}

// ErrNotConnected is a frame the agent cannot send: no connection delivers now.
var ErrNotConnected = errors.New("no connection to the server")

// Send writes frame on the connection that delivers.
func (s *Socket) Send(frame any) error {
	s.mutex.Lock()
	current := s.current
	s.mutex.Unlock()
	if current == nil {
		return ErrNotConnected
	}
	return current.write(frame)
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
		welcomed, err := s.connect(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch {
		case errors.Is(err, errNoWelcome):
			continue // the next dial starts at once (B82)
		case welcomed:
			wait = s.rhythm.BackoffFirst
		}
		if err := s.pause(ctx, wait); err != nil {
			return err
		}
		wait = min(2*wait, s.rhythm.BackoffCap)
	}
}

// pause waits before the next dial: wait with a fifth of jitter, at most HoldingCap while the
// agent holds a running run.
func (s *Socket) pause(ctx context.Context, wait time.Duration) error {
	if s.holding != nil && s.holding() {
		wait = min(wait, s.rhythm.HoldingCap)
	}
	wait += rand.N(wait/5 + 1) //nolint:gosec // G404: jitter needs no cryptographic randomness
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// errNoWelcome is a dial that got no welcome in time.
var errNoWelcome = errors.New("no welcome in time")

// connect dials once, says hello and serves the connection until it ends; it answers whether the
// leader welcomed it, and why it ended.
func (s *Socket) connect(ctx context.Context) (bool, error) {
	we := wideevent.Begin(s.emitter, "agent.connection")
	defer we.Emit()
	dialer := websocket.Dialer{Subprotocols: []string{protocol.Subprotocol}, HandshakeTimeout: handshakeTimeout}
	conn, response, err := dialer.DialContext(ctx, s.url, s.header)
	if response != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		we.Failure(err)
		return false, err
	}
	current := &connection{conn: conn}
	defer func() { _ = conn.Close() }()
	welcome, err := s.greet(current)
	if err != nil {
		we.Failure(err)
		return false, err
	}
	we.Int64("agent.generation", welcome.Generation).Int64("agent.epoch", welcome.Epoch)
	s.mutex.Lock()
	s.current = current
	s.mutex.Unlock()
	s.welcomed(*welcome)
	err = s.serve(ctx, current)
	s.mutex.Lock()
	s.current = nil
	s.mutex.Unlock()
	var closed *websocket.CloseError
	if errors.As(err, &closed) {
		we.Int("agent.close_code", closed.Code)
	}
	we.Err("agent.connection_end", err).Success()
	return true, err
}

// greet sends the hello and reads the welcome within WelcomeTimeout; a frame from the server
// feeds the self-fence's clock.
func (s *Socket) greet(current *connection) (*protocol.Welcome, error) {
	if err := current.write(s.hello()); err != nil {
		return nil, fmt.Errorf("hello: %w", err)
	}
	if err := current.conn.SetReadDeadline(time.Now().Add(s.rhythm.WelcomeTimeout)); err != nil {
		return nil, err
	}
	kind, data, err := current.conn.ReadMessage()
	if err != nil {
		if isTimeout(err) {
			return nil, errNoWelcome
		}
		return nil, fmt.Errorf("welcome: %w", err)
	}
	s.fence.frame()
	var welcome protocol.Welcome
	if kind != websocket.TextMessage {
		return nil, current.closeMalformed(errors.New("a binary frame before the welcome"))
	}
	if err := protocol.Decode(data, &welcome); err != nil {
		return nil, current.closeMalformed(err)
	}
	return &welcome, nil
}

// serve reads the connection's frames until it ends, pinging the server every PingInterval and
// ending a connection without a frame for IdleTimeout. Every frame, a ping or pong among them,
// feeds the self-fence's clock.
func (s *Socket) serve(ctx context.Context, current *connection) error {
	conn := current.conn
	alive := func() error {
		s.fence.frame()
		return conn.SetReadDeadline(time.Now().Add(s.rhythm.IdleTimeout))
	}
	conn.SetPongHandler(func(string) error { return alive() })
	conn.SetPingHandler(func(data string) error {
		if err := alive(); err != nil {
			return err
		}
		return conn.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(writeTimeout))
	})
	if err := alive(); err != nil {
		return err
	}
	done := make(chan struct{})
	defer close(done)
	go s.ping(ctx, conn, done)
	for {
		kind, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		if err := alive(); err != nil {
			return err
		}
		if kind != websocket.TextMessage {
			continue // the server sends no binary frames
		}
		frameType, err := protocol.TypeOf(data)
		if err != nil {
			return current.closeMalformed(err)
		}
		if s.frame != nil {
			s.frame(frameType, data)
		}
	}
}

// ping pings every PingInterval until done or ctx ends, and closes the connection at ctx's end.
func (s *Socket) ping(ctx context.Context, conn *websocket.Conn, done <-chan struct{}) {
	ticker := time.NewTicker(s.rhythm.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			closing := websocket.FormatCloseMessage(websocket.CloseGoingAway, "the agent stops")
			_ = conn.WriteControl(websocket.CloseMessage, closing, time.Now().Add(writeTimeout))
			_ = conn.Close() // ends the read
			return
		case <-ticker.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)); err != nil {
				_ = conn.Close() // a write that fails ends the connection
				return
			}
		}
	}
}

// isTimeout says whether err is a read deadline that passed.
func isTimeout(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

// connection is one connection, its writes one at a time.
type connection struct {
	conn    *websocket.Conn
	writing sync.Mutex
}

// write sends frame as a text frame within writeTimeout.
func (c *connection) write(frame any) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	if err := c.conn.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		return err
	}
	return c.conn.WriteJSON(frame)
}

// closeMalformed closes the connection with 1007 for a malformed frame (B82) and answers err.
func (c *connection) closeMalformed(err error) error {
	closing := websocket.FormatCloseMessage(websocket.CloseInvalidFramePayloadData, "a malformed frame")
	_ = c.conn.WriteControl(websocket.CloseMessage, closing, time.Now().Add(writeTimeout))
	return fmt.Errorf("%w: %w", protocol.ErrMalformed, err)
}
