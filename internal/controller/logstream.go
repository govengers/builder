package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
	"github.com/govengers/builder/internal/service"
)

// LogRoute is the WebSocket of a run's log (B72), behind the API key. UnitLogRoute is one unit
// attempt's (unit, and optionally attempt) and BuildLogRoute a units run's build's whole log
// (B128): routes of their own, so a server without them answers 404, never the run's log.
const (
	LogRoute      = BasePath + "/runs/:id/log"
	UnitLogRoute  = BasePath + "/runs/:id/unit-log"
	BuildLogRoute = BasePath + "/runs/:id/build-log"
)

// LogKindHeader marks an answer of UnitLogRoute and BuildLogRoute, a refusal included: a 404
// without it comes from a server that has no such route.
const LogKindHeader = "Builder-Log"

// logPruning is the reason of the close (1013, try again later) of a stream of a run whose
// prune housekeeping announced: whether the log stays is not established, and a client resumes
// by offset (B72, B75).
const logPruning = "the log is being pruned; try again"

// logPruned is the reason of the close (1008) of a stream of a run whose log housekeeping took
// (B75): final like offsetBeyondTheLog, the log never comes back.
const logPruned = "the log was pruned: the run ended longer ago than the retention"

// logTakenBack is the reason of the close (1013) of a unit's stream whose unit was taken back from
// its agent: the reader comes back and reads the next agent's log from its beginning (B128).
const logTakenBack = "the unit was taken back from its agent; its next log follows"

// offsetBeyondTheLog is the reason of the close (1008) of a stream asked for an offset past the
// end of a complete log: final, asking again is answered the same.
const offsetBeyondTheLog = "offset beyond the log"

// The rhythm of a log stream (B72).
const (
	pingInterval     = 30 * time.Second
	pongWait         = 15 * time.Second
	frameBytes       = 32 << 10
	controlReadLimit = 512
)

// LogController streams a run's log over a WebSocket (B72): binary frames of the log's bytes
// from the requested offset, then live; once the run ended and every byte was sent, one text
// frame with the run's end, then a normal close. A reader whose connection does not take a
// frame within WriteTimeout is dropped and resumes by offset: the server holds one frame per
// reader, never more.
type LogController struct {
	logs           *service.LogService
	holder         StreamHolder
	allowedOrigins []string
	writeTimeout   time.Duration
	upgrader       websocket.Upgrader
	// closing ends every stream at the server's shutdown, which Close waits for (LAY-003).
	mutex   sync.Mutex
	closing chan struct{}
	closed  bool
	streams sync.WaitGroup
}

// LogControllerOptions configures the LogController. LogService is required; AllowedOrigins
// are the origins a browser may connect from (empty: the server's own host); WriteTimeout is
// how long one frame may take (default 10 s).
type LogControllerOptions struct {
	LogService     *service.LogService
	AllowedOrigins []string
	WriteTimeout   time.Duration
	// Holder ends a stream whose identity is gone (a revoked key, a signed-out session) with
	// 4401; without it a stream lives until its run ends.
	Holder StreamHolder
}

// StreamHolder tracks an open stream's identity: gone closes when the identity the request
// authenticated with is gone; release ends the tracking.
type StreamHolder interface {
	Hold(request *http.Request) (gone <-chan struct{}, release func())
}

// The close of a stream whose identity is gone, code and reason as the live socket's (livewire).
const (
	closeIdentityGone  = 4401
	identityGoneReason = "the identity is gone"
)

const defaultWriteTimeout = 10 * time.Second

// NewLogController checks the options.
func NewLogController(options *LogControllerOptions) (*LogController, error) {
	if options == nil || options.LogService == nil {
		return nil, errors.New("controller: LogControllerOptions needs the LogService")
	}
	controller := &LogController{logs: options.LogService, holder: options.Holder, allowedOrigins: options.AllowedOrigins, writeTimeout: options.WriteTimeout, closing: make(chan struct{})}
	if controller.writeTimeout <= 0 {
		controller.writeTimeout = defaultWriteTimeout
	}
	controller.upgrader = websocket.Upgrader{ReadBufferSize: controlReadLimit, WriteBufferSize: frameBytes + 64, CheckOrigin: controller.allowedOrigin}
	return controller, nil
}

// Register adds the log's route to the API's router group, behind the API key.
func (c *LogController) Register(api gin.IRouter) {
	api.GET(LogRoute, c.stream(c.followRun))
	api.GET(UnitLogRoute, marked("unit"), c.stream(c.followUnit))
	api.GET(BuildLogRoute, marked("build"), c.stream(c.followBuild))
}

func marked(kind string) gin.HandlerFunc {
	return func(ginContext *gin.Context) { ginContext.Header(LogKindHeader, kind) }
}

// logFollow starts reading the log a route names of run.
type logFollow func(ctx context.Context, ginContext *gin.Context, run uuid.UUID) (*service.LogReader, error)

func (c *LogController) followRun(ctx context.Context, _ *gin.Context, run uuid.UUID) (*service.LogReader, error) {
	return c.logs.Follow(ctx, run)
}

func (c *LogController) followBuild(ctx context.Context, _ *gin.Context, run uuid.UUID) (*service.LogReader, error) {
	return c.logs.FollowBuild(ctx, run)
}

func (c *LogController) followUnit(ctx context.Context, ginContext *gin.Context, run uuid.UUID) (*service.LogReader, error) {
	unit := ginContext.Query("unit")
	attempt, err := strconv.Atoi(ginContext.DefaultQuery("attempt", "0"))
	if unit == "" || err != nil || attempt < 0 {
		return nil, livewire.Invalid(map[string]string{"unit": "a unit's import path or directory", "attempt": "an attempt, 1 or more"})
	}
	return c.logs.FollowUnit(ctx, run, unit, attempt)
}

// endFrame is the last frame of a log stream.
type endFrame struct {
	Type string `json:"type"`
	// Kind is "unit" or "build" on those logs' routes, absent on the run's (B128).
	Kind string `json:"kind,omitempty"`
	// Attempt and Generation name the log whose bytes were sent, as its opening frame did.
	Attempt    int     `json:"attempt,omitempty"`
	Generation *int64  `json:"generation,omitempty"`
	State      string  `json:"state"`
	Verdict    *string `json:"verdict"`
	ExitCode   *int    `json:"exitCode"`
	TimedOut   bool    `json:"timedOut"`
	Offset     int64   `json:"offset"`
}

func (c *LogController) stream(follow logFollow) gin.HandlerFunc {
	return func(ginContext *gin.Context) { c.serve(ginContext, follow) }
}

func (c *LogController) serve(ginContext *gin.Context, follow logFollow) {
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	run, offset, err := requestedLog(ginContext)
	if err != nil {
		writeRouteError(ginContext, err)
		return
	}
	we.Int64("log.offset", offset)
	reader, err := follow(ctx, ginContext, run)
	waits := errors.Is(err, service.ErrUnitWaits) // the stream opens and waits, as a queued run's does
	if err != nil && !waits {
		c.refuseFollow(ginContext, err)
		return
	}
	defer func() {
		if reader != nil {
			_ = reader.Close() // only the follower's file handle
		}
	}()
	if !c.begin() {
		ginContext.AbortWithStatus(http.StatusServiceUnavailable) // the server is stopping
		return
	}
	defer c.streams.Done()
	connection, err := c.upgrader.Upgrade(ginContext.Writer, ginContext.Request, nil)
	if err != nil {
		we.Err("log.upgrade_error", err)
		return // the upgrader answered the request
	}
	defer func() { _ = connection.Close() }() // the stream ended; its close says how
	streaming, stop := c.watch(ginContext.Request, connection)
	defer stop()
	if waits {
		if reader, err = c.await(streaming, ginContext, connection, run, follow); err != nil {
			we.Err("log.stream_error", err).Success()
			return
		}
	}
	if offset, err = c.open(connection, reader, offset, ginContext.Query("generation")); err != nil {
		we.Err("log.stream_error", err).Success()
		return
	}
	sent, err := c.send(streaming, connection, reader, offset)
	we.Int64("log.sent_bytes", sent-offset)
	// A reader that went or fell behind ends its stream; it resumes by offset, the server did
	// its part.
	we.Err("log.stream_error", err).Success()
}

// watch keeps an open stream alive; the context it answers ends when the server stops, the
// reader's identity is gone or the reader is.
func (c *LogController) watch(request *http.Request, connection *websocket.Conn) (context.Context, func()) {
	streaming, cancel := context.WithCancel(context.WithoutCancel(request.Context()))
	stopOnClose := c.cancelOnClose(cancel)
	stopOnGone := c.closeWhenGone(request, connection, cancel)
	go c.readControlFrames(connection, cancel)
	stopPinging := c.ping(streaming, connection, cancel)
	return streaming, func() {
		stopPinging()
		stopOnGone()
		stopOnClose()
		cancel()
	}
}

// requestedLog is the run and the offset a log route names.
func requestedLog(ginContext *gin.Context) (uuid.UUID, int64, error) {
	run, runError := uuid.Parse(ginContext.Param("id"))
	offset, offsetError := strconv.ParseInt(ginContext.DefaultQuery("offset", "0"), 10, 64)
	if runError != nil || offsetError != nil || offset < 0 {
		return uuid.Nil, 0, livewire.Invalid(map[string]string{"offset": "a byte offset, 0 or more", "id": "a run id"})
	}
	return run, offset, nil
}

// await waits, on an open stream, for the unit no agent took yet to get its log.
func (c *LogController) await(ctx context.Context, ginContext *gin.Context, connection *websocket.Conn, run uuid.UUID, follow logFollow) (*service.LogReader, error) {
	reader, err := service.AwaitLog(ctx, func(ctx context.Context) (*service.LogReader, error) { return follow(ctx, ginContext, run) })
	if err != nil {
		c.close(connection, websocket.CloseGoingAway, "the stream ended")
	}
	return reader, err
}

// openFrame is the first frame of a unit's and a build's log: which log is read, so that a reader
// that comes back by offset can name it (B128).
type openFrame struct {
	Type    string `json:"type"`
	Attempt int    `json:"attempt,omitempty"`
	// Generation is the fence of the assignment whose log is read, 0 for one made from the record.
	Generation int64 `json:"generation"`
	// Restarted says the reader named another generation: what follows is the log from its
	// beginning.
	Restarted bool `json:"restarted,omitempty"`
}

// open sends a unit's and a build's first frame, none for a run's log, and answers the offset the
// stream begins at. named is the generation the reader read before, empty for none.
func (c *LogController) open(connection *websocket.Conn, reader *service.LogReader, offset int64, named string) (int64, error) {
	if reader.Kind == "" {
		return offset, nil
	}
	opened := openFrame{Type: "opened", Attempt: reader.Attempt, Generation: reader.Generation()}
	// an offset counts only in the generation it was read from; a reader that names none read
	// none before, and its offset is one into the present log
	if named != "" && named != strconv.FormatInt(opened.Generation, 10) {
		opened.Restarted, offset = true, 0
	}
	message, err := json.Marshal(opened)
	if err != nil {
		return offset, err
	}
	return offset, c.write(connection, websocket.TextMessage, message)
}

// refuseFollow answers a log stream that could not start: the closes of B75 for a pruned log
// and one being pruned, a route error otherwise.
func (c *LogController) refuseFollow(ginContext *gin.Context, err error) {
	we := wideevent.FromContext(ginContext.Request.Context())
	switch {
	case errors.Is(err, model.ErrFilesPruned):
		we.Bool("log.pruned", true)
		c.refuse(ginContext, websocket.ClosePolicyViolation, logPruned)
	case errors.Is(err, model.ErrFilesPruning):
		we.Bool("log.pruning", true)
		c.refuse(ginContext, websocket.CloseTryAgainLater, logPruning)
	default:
		writeRouteError(ginContext, err)
	}
}

// refuse upgrades the request and closes the stream at once with code and reason: within B72,
// 1008 is a final no a client does not ask again, 1013 one it resumes after.
func (c *LogController) refuse(ginContext *gin.Context, code int, reason string) {
	if !c.begin() {
		ginContext.AbortWithStatus(http.StatusServiceUnavailable) // the server is stopping
		return
	}
	defer c.streams.Done()
	connection, err := c.upgrader.Upgrade(ginContext.Writer, ginContext.Request, nil)
	if err != nil {
		wideevent.FromContext(ginContext.Request.Context()).Err("log.upgrade_error", err)
		return // the upgrader answered the request
	}
	defer func() { _ = connection.Close() }() // the close frame says why
	c.close(connection, code, reason)
	wideevent.FromContext(ginContext.Request.Context()).Success()
}

// send writes the log from offset until the end frame and closes the stream; it answers the
// offset reached.
func (c *LogController) send(ctx context.Context, connection *websocket.Conn, reader *service.LogReader, offset int64) (int64, error) {
	frame := make([]byte, frameBytes)
	for {
		size, complete, err := reader.Wait(ctx, offset)
		if errors.Is(err, service.ErrTakenBack) {
			c.close(connection, websocket.CloseTryAgainLater, logTakenBack)
			return offset, nil
		}
		if errors.Is(err, runlog.ErrPruned) {
			c.close(connection, websocket.CloseTryAgainLater, logPruning)
			return offset, nil
		}
		if err != nil {
			c.close(connection, websocket.CloseGoingAway, "the stream ended")
			return offset, err
		}
		// only a reader of a complete log gets an end past it (design B163)
		if offset > size && (!complete || !reader.PastEndIsEnd()) {
			c.close(connection, websocket.ClosePolicyViolation, offsetBeyondTheLog)
			return offset, nil
		}
		offset, err = c.sendBytes(connection, reader, frame, offset, size)
		if errors.Is(err, errStreamEnded) {
			return offset, nil
		}
		if err != nil {
			return offset, err
		}
		if complete {
			return c.finishStream(ctx, connection, reader, offset)
		}
	}
}

// finishStream sends what a complete log may still owe its reader, the line that says what is
// missing, and the end frame. The frame names the offset the reader has reached by its own count,
// that line included.
func (c *LogController) finishStream(ctx context.Context, connection *websocket.Conn, reader *service.LogReader, offset int64) (int64, error) {
	if line := reader.Lacking(offset); line != nil {
		if err := c.write(connection, websocket.BinaryMessage, line); err != nil {
			reader.Dropped()
			return offset, err
		}
		offset += int64(len(line))
	}
	return offset, c.end(ctx, connection, reader, offset)
}

// errStreamEnded is a stream sendBytes closed with its final frame.
var errStreamEnded = errors.New("the stream was closed")

// sendBytes writes the log's bytes from offset up to size in frames and answers the offset
// reached; errStreamEnded once it closed the stream for a pruned log.
func (c *LogController) sendBytes(connection *websocket.Conn, reader *service.LogReader, frame []byte, offset, size int64) (int64, error) {
	for offset < size {
		// Housekeeping marks a run before it removes its log (B75): from the mark on, not a byte
		// more, whatever the reader holds open.
		if reader.Pruned() {
			c.close(connection, websocket.CloseTryAgainLater, logPruning)
			return offset, errStreamEnded
		}
		read, err := reader.ReadAt(frame[:min(int64(frameBytes), size-offset)], offset)
		if err != nil && reader.Pruned() {
			c.close(connection, websocket.CloseTryAgainLater, logPruning)
			return offset, errStreamEnded
		}
		if err != nil {
			c.close(connection, websocket.CloseInternalServerErr, "the log could not be read")
			return offset, err
		}
		if err := c.write(connection, websocket.BinaryMessage, frame[:read]); err != nil {
			reader.Dropped()
			return offset, err
		}
		offset += int64(read)
	}
	return offset, nil
}

// end sends the end frame from the record and closes normally.
func (c *LogController) end(ctx context.Context, connection *websocket.Conn, reader *service.LogReader, offset int64) error {
	ending, err := reader.Ended(ctx)
	if err != nil {
		c.close(connection, websocket.CloseInternalServerErr, "the run could not be read")
		return err
	}
	// The end frame is admitted against the prune (B75): a run marked in the record gets the
	// final 1008, one whose prune is announced a resumable close, never a verdict; a prune
	// announced after the admission comes after the end frame, which every byte of the log
	// preceded.
	if ending.Pruned {
		c.close(connection, websocket.ClosePolicyViolation, logPruned)
		return nil
	}
	if !reader.AdmitEnd() {
		c.close(connection, websocket.CloseTryAgainLater, logPruning)
		return nil
	}
	frame := endFrame{Type: "end", Kind: reader.Kind, State: string(ending.State), ExitCode: ending.ExitCode, TimedOut: ending.TimedOut, Offset: offset}
	if reader.Kind != "" {
		frame.Attempt, frame.Generation = reader.Attempt, new(reader.Generation())
	}
	if ending.Verdict != "" {
		frame.Verdict = new(string(ending.Verdict))
	}
	if err := connection.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
		return err
	}
	if err := connection.WriteJSON(frame); err != nil {
		return err
	}
	c.close(connection, websocket.CloseNormalClosure, "")
	return nil
}

func (c *LogController) write(connection *websocket.Conn, messageType int, data []byte) error {
	if err := connection.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
		return err
	}
	return connection.WriteMessage(messageType, data)
}

func (c *LogController) close(connection *websocket.Conn, code int, reason string) {
	_ = connection.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason), time.Now().Add(c.writeTimeout)) // a gone peer needs no close
}

// readControlFrames reads what the client sends, pongs and its close, so they are answered;
// the stream ends when the client goes.
func (c *LogController) readControlFrames(connection *websocket.Conn, cancel context.CancelFunc) {
	defer cancel()
	defer func() { _ = recover() }() // a panic only ends this reader's stream (CON-001)
	connection.SetReadLimit(controlReadLimit)
	// A client that answers no ping within pongWait is gone (B72); every pong extends the
	// deadline.
	extend := func() error { return connection.SetReadDeadline(time.Now().Add(pingInterval + pongWait)) }
	if extend() != nil {
		return
	}
	connection.SetPongHandler(func(string) error { return extend() })
	for {
		if _, _, err := connection.NextReader(); err != nil {
			return
		}
	}
}

// ping sends a ping every 30 s (B72), a schedule, not a poll; the returned function stops it.
func (c *LogController) ping(ctx context.Context, connection *websocket.Conn, failed context.CancelFunc) func() {
	ticker := time.NewTicker(pingInterval)
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover() }() // a panic only ends the pings (CON-001)
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if connection.WriteControl(websocket.PingMessage, nil, time.Now().Add(c.writeTimeout)) != nil {
					failed() // a client that takes no ping is gone
					return
				}
			}
		}
	}()
	return func() {
		ticker.Stop()
		close(done)
	}
}

// begin counts a new stream in, unless the server is closing.
func (c *LogController) begin() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.closed {
		return false
	}
	c.streams.Add(1)
	return true
}

// cancelOnClose cancels a stream when the server closes; the returned function stops watching.
func (c *LogController) cancelOnClose(cancel context.CancelFunc) func() {
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the watch
		select {
		case <-c.closing:
			cancel()
		case <-done:
		}
	}()
	return func() { close(done) }
}

// closeWhenGone closes the stream with 4401 the moment its identity is gone (B1: pushed by the
// revocation or the sign-out, never polled); the returned function stops watching.
func (c *LogController) closeWhenGone(request *http.Request, connection *websocket.Conn, cancel context.CancelFunc) func() {
	if c.holder == nil {
		return func() {}
	}
	gone, release := c.holder.Hold(request)
	done := make(chan struct{})
	go func() {
		defer func() { _ = recover() }() // CON-001: a panic here only ends the watch
		select {
		case <-gone:
			c.close(connection, closeIdentityGone, identityGoneReason)
			cancel()
		case <-done:
		}
	}()
	return func() {
		close(done)
		release()
	}
}

// Close ends every log stream with 1001 (going away) and waits for them within ctx, at the
// server's shutdown (LAY-003): the clients resume by offset at the next server.
func (c *LogController) Close(ctx context.Context) error {
	c.mutex.Lock()
	if !c.closed {
		c.closed = true
		close(c.closing)
	}
	c.mutex.Unlock()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		defer func() { _ = recover() }() // CON-001: a panic here only ends the wait
		c.streams.Wait()
	}()
	select {
	case <-ended:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("close the log streams: %w", ctx.Err())
	}
}

// allowedOrigin lets a client without an Origin (the CLI) and a browser of an allowed origin
// connect; without allowed origins only the server's own host.
func (c *LogController) allowedOrigin(request *http.Request) bool {
	origin := request.Header.Get("Origin")
	if origin == "" {
		return true
	}
	if len(c.allowedOrigins) > 0 {
		return slices.Contains(c.allowedOrigins, origin)
	}
	parsed, err := url.Parse(origin)
	return err == nil && parsed.Host == request.Host
}
