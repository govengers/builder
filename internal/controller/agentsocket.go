package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// AgentSocketRoute is the agents' WebSocket (design B82), outside the livewire registry and the
// OpenAPI document: an agent key authenticates it, and the protocol is versioned by its
// subprotocol.
const AgentSocketRoute = protocol.Route

// The rhythm of an agent socket (B82, RT-005): a ping every 5 s from both sides, a connection
// without any frame for 15 s ends, a hello within 10 s.
const (
	agentPingInterval = 5 * time.Second
	agentIdleTimeout  = 15 * time.Second
	agentHelloTimeout = 10 * time.Second
	agentWriteTimeout = 5 * time.Second
	agentReadLimit    = 4 << 20
	// agentCloseTimeout bounds how long the server's stop reads an agent's frames after its close,
	// for the agent's answer (B86, B89), as the agent's stop waits for the leader's.
	agentCloseTimeout = 10 * time.Second
)

// AgentSocketController serves the agents' socket (B82): it authenticates an agent key, reads
// the hello, has the hub record the connection and answers welcome, then pings and reads frames
// until the connection ends. Close waits for every connection's end at the server's stop.
type AgentSocketController struct {
	hub      *service.AgentHub
	keys     *service.KeyService
	rhythm   AgentRhythm
	bounds   model.TreeBounds
	executes bool
	upgrader websocket.Upgrader
	mutex    sync.Mutex
	closed   bool
	sockets  sync.WaitGroup
	// live are the sockets being served, so the stop can end those whose agents did not answer
	// its close by the stop's own bound.
	live map[*agentSocket]struct{}
	// keyRead, when a test set it, hears that a dial's key was read and found active, before its
	// hello is read: the moment a revocation races the hub's Connect (B82).
	keyRead atomic.Pointer[func()]
}

// AgentSocketControllerOptions configures the controller; AgentHub and KeyService are required,
// Rhythm's zero fields take B82's values.
type AgentSocketControllerOptions struct {
	AgentHub   *service.AgentHub
	KeyService *service.KeyService
	Rhythm     AgentRhythm
	// WorkspaceBounds are the configured bounds of a workspace, named in every welcome (B82).
	WorkspaceBounds model.TreeBounds
	// ServerExecutes is a server that executes the runs itself (EXECUTION=server): it refuses every
	// agent's hello with 4410, so an agent started beside it says why it gets no run (W8g).
	ServerExecutes bool
}

// AgentRhythm is an agent socket's timing (B82, RT-005): a ping every PingInterval (5 s), the end
// of a connection without any frame for IdleTimeout (15 s), a hello within HelloTimeout (10 s),
// and at the server's stop the agent's answer to its close within CloseTimeout (10 s, B89).
type AgentRhythm struct {
	PingInterval, IdleTimeout, HelloTimeout, CloseTimeout time.Duration
}

// NewAgentSocketController checks the options.
func NewAgentSocketController(options *AgentSocketControllerOptions) (*AgentSocketController, error) {
	if options == nil || options.AgentHub == nil || options.KeyService == nil || options.WorkspaceBounds.MaximumFiles <= 0 || options.WorkspaceBounds.MaximumBytes <= 0 {
		return nil, errors.New("controller: AgentSocketControllerOptions needs the AgentHub, the KeyService and the WorkspaceBounds")
	}
	controller := &AgentSocketController{hub: options.AgentHub, keys: options.KeyService, bounds: options.WorkspaceBounds, executes: options.ServerExecutes, rhythm: AgentRhythm{
		PingInterval: cmp.Or(options.Rhythm.PingInterval, agentPingInterval),
		IdleTimeout:  cmp.Or(options.Rhythm.IdleTimeout, agentIdleTimeout),
		HelloTimeout: cmp.Or(options.Rhythm.HelloTimeout, agentHelloTimeout),
		CloseTimeout: cmp.Or(options.Rhythm.CloseTimeout, agentCloseTimeout),
	}, live: map[*agentSocket]struct{}{}}
	controller.upgrader = websocket.Upgrader{
		Subprotocols: []string{protocol.Subprotocol},
		// An agent is no browser: a dial that carries an Origin is a browser's, refused.
		CheckOrigin: func(request *http.Request) bool { return request.Header.Get("Origin") == "" },
	}
	return controller, nil
}

// Register adds the agents' socket to the router, outside the API key's middleware and before
// the check of the leadership: a server that does not lead closes the dial with 4503.
func (c *AgentSocketController) Register(router gin.IRouter) {
	router.GET(AgentSocketRoute, c.serve)
}

// RefuseAgent upgrades an agent's dial and closes it with 4503: a standby's answer (B81, B82).
func RefuseAgent(writer http.ResponseWriter, request *http.Request) {
	upgrader := websocket.Upgrader{
		Subprotocols: []string{protocol.Subprotocol},
		CheckOrigin:  func(request *http.Request) bool { return request.Header.Get("Origin") == "" },
	}
	connection, err := upgrader.Upgrade(writer, request, nil)
	if err != nil {
		return // the upgrader answered the request
	}
	refused := newAgentSocket(connection, 0)
	refused.Close(protocol.CloseNotLeader, "not the leader")
	refused.end()
}

func (c *AgentSocketController) serve(ginContext *gin.Context) {
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	if !c.begin() {
		ginContext.AbortWithStatus(http.StatusServiceUnavailable) // the server is stopping
		return
	}
	defer c.sockets.Done()
	connection, err := c.upgrader.Upgrade(ginContext.Writer, ginContext.Request, nil)
	if err != nil {
		we.Err("agent.upgrade_error", err)
		return // the upgrader answered the request
	}
	socket := newAgentSocket(connection, c.rhythm.CloseTimeout)
	c.track(socket, true)
	defer func() {
		socket.Close(websocket.CloseNormalClosure, "")
		socket.end()
		c.track(socket, false)
	}()
	key, generation, outcome := c.open(ctx, ginContext.Request, socket)
	we.String("agent.connection", outcome)
	switch outcome {
	case service.ConnectionAccepted:
	case "": // refused by the hub, which counted it
		we.Success()
		return
	default:
		c.hub.Counted(outcome)
		we.Success()
		return
	}
	we.UUID("agent.key", key).Int64("agent.generation", generation)
	reason := c.follow(socket, key, generation)
	c.hub.Disconnect(ctx, key, generation, reason)
	we.String("agent.disconnect", reason).Int("agent.close_code", socket.closeCode())
	if answered, asked := socket.closeAnswered(); asked {
		// the server's stop: the agent's frames before its answer are all read (B89)
		we.Bool("agent.close_answered", answered)
		if !answered {
			we.Bool("degraded", true)
		}
	}
	we.Success()
}

// track adds a socket being served to live, or takes it out.
func (c *AgentSocketController) track(socket *agentSocket, serving bool) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if serving {
		c.live[socket] = struct{}{}
	} else {
		delete(c.live, socket)
	}
}

// open runs the handshake (B82): the leadership, an active agent key, the subprotocol, the hello
// within 10 s, the hub's record of the connection and welcome. It answers the dial's outcome;
// a refused dial is closed with its code.
func (c *AgentSocketController) open(ctx context.Context, request *http.Request, socket *agentSocket) (uuid.UUID, int64, string) {
	// The leadership first: a paused server reads no key (B81).
	if err := c.hub.Admit(); err != nil {
		socket.Close(protocol.CloseNotLeader, "not the leader")
		return uuid.Nil, 0, service.ConnectionNotLeader
	}
	key, err := c.agentKey(ctx, request)
	switch {
	case errors.Is(err, errNotAnAgentKey) || errors.Is(err, model.ErrNotFound):
		wideevent.FromContext(ctx).Err("agent.key_error", err)
		socket.Close(protocol.CloseUnauthorized, "not an active agent key")
		return uuid.Nil, 0, service.ConnectionUnauthorized
	case err != nil:
		wideevent.FromContext(ctx).Err("agent.key_error", err)
		socket.Close(websocket.CloseTryAgainLater, "the key could not be read")
		return uuid.Nil, 0, service.ConnectionFailed
	}
	if heard := c.keyRead.Load(); heard != nil {
		(*heard)()
	}
	if socket.connection.Subprotocol() != protocol.Subprotocol {
		socket.Close(protocol.CloseVersion, "the server speaks "+protocol.Subprotocol)
		return uuid.Nil, 0, service.ConnectionVersion
	}
	socket.connection.SetReadLimit(agentReadLimit) // the hello's too
	hello, outcome := readHello(socket, c.rhythm.HelloTimeout)
	if outcome != "" {
		return uuid.Nil, 0, outcome
	}
	if c.executes {
		socket.Close(protocol.CloseServerExecutes, "the server executes the runs itself (EXECUTION=server)")
		return uuid.Nil, 0, service.ConnectionExecutes
	}
	c.sayHello(ctx, hello)
	generation, admitted, err := c.hub.Connect(ctx, key.ID, model.AgentConnection{
		Session: hello.Session, Version: hello.Version, Capacity: hello.Capacity.Runs, Draining: hello.Capacity.Draining, NoRoom: hello.Capacity.NoRoom, Unprepared: hello.Capacity.Unprepared, GoArch: hello.GoArch, GoLevel: hello.GoAMD64 + hello.GoARM64, Runtime: string(hello.Runtime), Projects: hello.Projects,
		PartFiles: slices.Contains(hello.Capabilities, protocol.CapabilityPartFiles),
		Holding:   heldRuns(key.ID, hello), Abandoned: abandonedRuns(hello),
		Limits: model.AgentLimits{CPUs: hello.Limits.CPUs, MemoryBytes: hello.Limits.Memory, Processes: hello.Limits.Processes, TmpfsBytes: hello.Limits.Tmpfs},
	}, socket)
	if err != nil {
		// The hub counted the outcome.
		wideevent.FromContext(ctx).Err("agent.connect_error", err)
		switch {
		case errors.Is(err, leadership.ErrNotLeading):
			socket.Close(protocol.CloseNotLeader, "not the leader")
			return uuid.Nil, 0, ""
		case errors.Is(err, model.ErrNotFound):
			socket.Close(protocol.CloseUnauthorized, "not an active agent key")
			return uuid.Nil, 0, ""
		}
		socket.Close(websocket.CloseInternalServerErr, "the record refused the connection")
		return uuid.Nil, 0, ""
	}
	c.welcome(socket, key.ID, generation, admitted)
	return key.ID, generation, service.ConnectionAccepted
}

// sayHello puts what the hello says of the agent on its connection's event: the leader reads the
// architecture from there until W11's dispatch keeps it (B130); a restricted agent's projects,
// those no project has the name of among them (B158).
func (c *AgentSocketController) sayHello(ctx context.Context, hello *protocol.Hello) {
	we := wideevent.FromContext(ctx).String("agent.goarch", hello.GoArch).String("agent.go_level", hello.GoAMD64+hello.GoARM64).
		String("agent.runtime", model.AgentRuntime(string(hello.Runtime)))
	if len(hello.Projects) > 0 {
		we.String("agent.projects", strings.Join(hello.Projects, ",")).
			String("agent.projects_unknown", strings.Join(c.hub.UnknownProjects(hello.Projects), ","))
	}
}

// welcome sends the welcome and the settled frames that follow it (B82, B86); then the frames
// the hub kept for the connection go.
func (c *AgentSocketController) welcome(socket *agentSocket, key uuid.UUID, generation int64, admitted service.AgentWelcome) {
	targets, poolGeneration := c.hub.PoolTargets(admitted.Scope) // the pool's targets as they stand (B91); a change follows as its own frame
	frames := []any{protocol.Welcome{
		Type: protocol.TypeWelcome, Epoch: c.hub.Epoch(), Generation: generation, GraceSeconds: int(c.hub.Grace() / time.Second),
		FenceSeconds: protocol.FenceBound(c.hub.Fence() / time.Second),
		Assignments:  admitted.Assignments, PoolTargets: targets, PoolGeneration: poolGeneration,
		WorkspaceBounds: &protocol.WorkspaceBounds{MaximumFiles: c.bounds.MaximumFiles, MaximumBytes: c.bounds.MaximumBytes},
	}}
	for _, resend := range admitted.Resends { // before `settled`, at which the agent deletes its log
		frames = append(frames, resend)
	}
	for _, settled := range admitted.Settled {
		frames = append(frames, settled)
	}
	for _, frame := range frames {
		if err := socket.Send(frame); err != nil {
			socket.Close(websocket.CloseAbnormalClosure, "")
			break
		}
	}
	c.hub.PoolWelcomed(key, generation, poolGeneration)
	if admitted.Sent != nil {
		admitted.Sent()
	}
}

// heldRuns are the runs a hello holds, with their fences and the outcomes the agent kept (B86).
func heldRuns(key uuid.UUID, hello *protocol.Hello) []model.HeldRun {
	held := make([]model.HeldRun, 0, len(hello.Holding))
	for _, run := range hello.HeldAssignments() {
		entry := model.HeldRun{Run: run.Assignment, Fence: run.Fence, LogBytes: run.LogBytes, ResultsFollow: run.UnitResults != nil}
		if run.Outcome != nil {
			entry.Verdict = &model.AgentVerdict{
				Agent: key, Fence: run.Fence, Digest: run.Digest, LogBytes: run.LogBytes, AgentStages: run.Stages, AgentLoad: run.Load, Unprepared: run.Unprepared,
				Outcome: run.Outcome.Model(),
			}
		}
		held = append(held, entry)
	}
	return held
}

// abandonedRuns are the runs a hello stopped for a lost leader (B85).
func abandonedRuns(hello *protocol.Hello) []model.HeldRun {
	abandoned := make([]model.HeldRun, 0, len(hello.Abandoned))
	for _, run := range hello.Abandoned {
		abandoned = append(abandoned, model.HeldRun{Run: run.Assignment, Fence: run.Fence})
	}
	return abandoned
}

// agentKey is the active agent key of the dial's `Authorization: Bearer`.
func (c *AgentSocketController) agentKey(ctx context.Context, request *http.Request) (*model.APIKey, error) {
	presented, found := strings.CutPrefix(request.Header.Get("Authorization"), "Bearer ")
	if !found || strings.TrimSpace(presented) == "" {
		return nil, fmt.Errorf("no bearer key: %w", errNotAnAgentKey)
	}
	// The dial is a request in name only: nothing of the agent's end cuts its reads.
	reading, cancel := database.BoundContext(ctx, agentWriteTimeout)
	defer cancel()
	key, err := c.keys.Authenticate(reading, strings.TrimSpace(presented))
	if err != nil {
		return nil, err
	}
	if key.Role != model.RoleAgent {
		return nil, fmt.Errorf("a key of role %s: %w", key.Role, errNotAnAgentKey)
	}
	return key, nil
}

// errNotAnAgentKey is a dial without an active agent key: 4401.
var errNotAnAgentKey = errors.New("not an active agent key")

// readHello reads the first frame within timeout; an empty outcome is a valid hello.
func readHello(socket *agentSocket, timeout time.Duration) (*protocol.Hello, string) {
	_ = socket.connection.SetReadDeadline(time.Now().Add(timeout))
	kind, data, err := socket.connection.ReadMessage()
	var timedOut net.Error
	switch {
	case errors.As(err, &timedOut) && timedOut.Timeout():
		socket.Close(protocol.CloseNoHello, "no hello in time")
		return nil, service.ConnectionNoHello
	case err != nil:
		socket.Close(websocket.CloseAbnormalClosure, "")
		return nil, service.ConnectionNoHello
	case kind != websocket.TextMessage:
		socket.Close(websocket.CloseInvalidFramePayloadData, "the first frame is a hello")
		return nil, service.ConnectionMalformed
	}
	var hello protocol.Hello
	if err := protocol.Decode(data, &hello); err != nil {
		socket.Close(websocket.CloseInvalidFramePayloadData, truncate(err.Error()))
		return nil, service.ConnectionMalformed
	}
	return &hello, ""
}

// follow pings and reads the connection's frames until it ends, and answers why it ended.
// Frames of a type this version does not handle are ignored (B82).
func (c *AgentSocketController) follow(socket *agentSocket, key uuid.UUID, generation int64) string {
	alive := func() { socket.alive(c.rhythm.IdleTimeout) }
	alive()
	socket.connection.SetReadLimit(agentReadLimit)
	socket.connection.SetPongHandler(func(string) error { alive(); return nil })
	socket.connection.SetPingHandler(func(data string) error {
		alive()
		if socket.closing.Load() { // after the server's close no frame goes out: the read goes on for the answer
			return nil
		}
		err := socket.connection.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(agentWriteTimeout))
		if errors.Is(err, websocket.ErrCloseSent) {
			return nil // a close went out meanwhile: the read goes on, as gorilla's own ping handler does
		}
		return err
	})
	stopPinging := socket.ping(c.rhythm.PingInterval)
	defer stopPinging()
	for {
		kind, data, err := socket.connection.ReadMessage()
		if err != nil {
			return socket.endReason(err)
		}
		alive()
		if kind != websocket.TextMessage {
			if err := c.hub.ReceiveLog(key, generation, data); err != nil { // log bytes (B89)
				socket.Close(websocket.CloseInvalidFramePayloadData, "a malformed frame")
				return service.DisconnectMalformed
			}
			continue
		}
		frameType, err := protocol.TypeOf(data)
		if err != nil {
			socket.Close(websocket.CloseInvalidFramePayloadData, "a malformed frame")
			return service.DisconnectMalformed
		}
		// A frame of an older connection is dropped; one the hub cannot decode ends the connection.
		if err := c.hub.Receive(key, generation, frameType, data); err != nil {
			socket.Close(websocket.CloseInvalidFramePayloadData, "a malformed frame")
			return service.DisconnectMalformed
		}
	}
}

func (c *AgentSocketController) begin() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return false
	}
	c.sockets.Add(1)
	return true
}

// Close closes every agent connection (1001) and waits for their ends within ctx (LAY-003): each
// reads on until its agent answers the close or CloseTimeout passes (B89), so the frames the agent
// sent before its answer reach the hub and none is reset away; one still open when ctx ends is
// ended then.
func (c *AgentSocketController) Close(ctx context.Context) error {
	c.mutex.Lock()
	c.closed = true
	c.mutex.Unlock()
	if err := c.hub.Close(ctx); err != nil {
		return err
	}
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		defer func() { _ = recover() }() // CON-001: a panic here only ends the wait
		c.sockets.Wait()
	}()
	select {
	case <-ended:
		return nil
	case <-ctx.Done():
		// the stop's bound passed before every agent answered: those connections end now
		c.mutex.Lock()
		for socket := range c.live {
			socket.end()
		}
		c.mutex.Unlock()
		return fmt.Errorf("close the agent sockets: %w", ctx.Err())
	}
}

// truncate keeps a close reason within the 123 bytes a close frame carries.
func truncate(reason string) string {
	const maximum = 120
	if len(reason) <= maximum {
		return reason
	}
	return reason[:maximum]
}

// agentSocket is one agent connection: its writes serialised, closed once with the first code.
// The server's stop (1001) completes the close handshake: it writes its close and reads on, the
// frames still handled, until the agent's answer or closeTimeout, and only then ends the
// connection (B89); every other close ends it at once.
type agentSocket struct {
	connection   *websocket.Conn
	closeTimeout time.Duration
	writes       sync.Mutex
	once         sync.Once
	ended        sync.Once
	mutex        sync.Mutex
	code         int
	closeBy      time.Time   // the stop's close: the read's last moment
	answered     bool        // the agent answered the stop's close
	closing      atomic.Bool // the stop's close went out: no frame follows it
}

func newAgentSocket(connection *websocket.Conn, closeTimeout time.Duration) *agentSocket {
	return &agentSocket{connection: connection, closeTimeout: closeTimeout}
}

// Close sends the close frame with code and reason, once. The server's stop keeps the connection
// for the agent's answer (end comes after the read's end); every other close ends it at once.
func (s *agentSocket) Close(code int, reason string) {
	s.once.Do(func() {
		s.mutex.Lock()
		s.code = code
		handshake := code == closeGoingAway && s.closeTimeout > 0
		if handshake {
			s.closeBy = time.Now().Add(s.closeTimeout)
		}
		s.mutex.Unlock()
		if handshake {
			// before the close goes out: a ping read meanwhile gets no pong, whose write would fail
			// with ErrCloseSent and end the read (B89)
			s.closing.Store(true)
			_ = s.connection.SetReadDeadline(s.closeBy)
		}
		if code != websocket.CloseAbnormalClosure {
			_ = s.connection.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason), time.Now().Add(agentWriteTimeout))
		}
		if !handshake {
			s.end()
		}
	})
}

// alive extends the read's deadline by idle after a frame; after the stop's close the deadline
// stays the close's.
func (s *agentSocket) alive(idle time.Duration) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if !s.closeBy.IsZero() {
		_ = s.connection.SetReadDeadline(s.closeBy)
		return
	}
	_ = s.connection.SetReadDeadline(time.Now().Add(idle))
}

// end ends the connection, once.
func (s *agentSocket) end() {
	s.ended.Do(func() { _ = s.connection.Close() })
}

// closeAnswered says, for the stop's close (asked), whether the agent answered it before the read
// ended: the read ended with the agent's close frame.
func (s *agentSocket) closeAnswered() (answered, asked bool) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.answered, !s.closeBy.IsZero()
}

func (s *agentSocket) closeCode() int {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.code
}

// Send writes one text frame within the write timeout.
func (s *agentSocket) Send(frame any) error {
	s.writes.Lock()
	defer s.writes.Unlock()
	_ = s.connection.SetWriteDeadline(time.Now().Add(agentWriteTimeout))
	return s.connection.WriteJSON(frame)
}

// ping pings every interval until the returned function stops it or a ping fails.
func (s *agentSocket) ping(interval time.Duration) func() {
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the pings
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if s.connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(agentWriteTimeout)) != nil {
					return
				}
			}
		}
	}()
	return func() { close(done) }
}

// endReason says why the reading ended: the hub's close (its code), the idle bound, or the
// agent or the network.
func (s *agentSocket) endReason(err error) string {
	var closed *websocket.CloseError
	// gorilla's 1006 is a TCP end without a close frame: no answer
	if s.closing.Load() && errors.As(err, &closed) && closed.Code != websocket.CloseAbnormalClosure {
		s.mutex.Lock()
		s.answered = true
		s.mutex.Unlock()
	}
	switch s.closeCode() {
	case protocol.CloseReplaced:
		return service.DisconnectReplaced
	case protocol.CloseUnauthorized:
		return service.DisconnectRevoked
	case protocol.CloseTryAgain:
		return service.DisconnectUnchecked
	case closeGoingAway:
		return service.DisconnectShutdown
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		s.Close(websocket.CloseAbnormalClosure, "")
		return service.DisconnectIdle
	}
	return service.DisconnectClosed
}

// closeGoingAway is the hub's close at the server's stop.
const closeGoingAway = 1001
