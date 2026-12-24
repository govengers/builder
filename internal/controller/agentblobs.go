package controller

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/blobs"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// AgentBlobRoute takes and serves the files between agents (design B144) by their sha256:
// `?assignment=<id>` names the caller's running assignment, a PUT `name` and `executable` besides.
const AgentBlobRoute = "/api/v1/agents/blobs/:sha256"

const (
	// agentBlobStall bounds each step of a transfer: a file takes as long as its network does,
	// and one that stops moving is cut.
	agentBlobStall = time.Minute
	// agentBlobBuffer is what a download moves between two of its deadlines.
	agentBlobBuffer = 256 << 10
)

// AgentBlobsController serves AgentBlobs, authenticated as AgentObjectsController is, outside the
// API key's middleware.
type AgentBlobsController struct {
	blobs *service.AgentBlobs
	stall time.Duration
}

// NewAgentBlobsController checks the service.
func NewAgentBlobsController(agentBlobs *service.AgentBlobs) (*AgentBlobsController, error) {
	if agentBlobs == nil {
		return nil, errors.New("controller: the AgentBlobs are required")
	}
	return &AgentBlobsController{blobs: agentBlobs, stall: agentBlobStall}, nil
}

// Register adds the routes to the router, outside the API key's middleware.
func (c *AgentBlobsController) Register(router gin.IRouter) {
	router.HEAD(AgentBlobRoute, c.download)
	router.GET(AgentBlobRoute, c.download)
	router.PUT(AgentBlobRoute, c.upload)
}

// upload takes a file. Its body is read only when the server does not have the hash, so a client
// that waits for `100 Continue` sends nothing otherwise: 200 then, 201 for bytes it kept.
func (c *AgentBlobsController) upload(ginContext *gin.Context) {
	assigned, hash, ok := c.authorize(ginContext)
	if !ok {
		return
	}
	name := ginContext.Query("name")
	executable, err := strconv.ParseBool(ginContext.DefaultQuery("executable", "false"))
	if !model.IsBlobName(name) || err != nil {
		writeRouteError(ginContext, livewire.Invalid(map[string]string{"name": "a clean relative path", "executable": "true or false"}))
		return
	}
	length := ginContext.Request.ContentLength
	if length < 0 {
		ginContext.AbortWithStatus(http.StatusLengthRequired)
		return
	}
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	connection := http.NewResponseController(ginContext.Writer)
	deadline := newStallDeadline(c.stall, connection.SetReadDeadline, we)
	stop := atContextsEnd(ctx, deadline.end)
	body := &countingReader{reader: deadlineReader{reader: ginContext.Request.Body, deadline: deadline}}
	created, err := c.blobs.Put(ctx, assigned, service.Upload{Name: name, SHA256: hash, Bytes: length, Executable: executable, Content: body})
	stop()
	we.Int64("blob.received_bytes", body.count).Int64("blob.bytes", length)
	// The server's write timeout counts from the request's start, which an upload outlasts.
	if deadlineError := connection.SetWriteDeadline(time.Now().Add(c.stall)); deadlineError != nil {
		we.Err("blob.deadline_error", deadlineError)
	}
	answerUpload(ginContext, created, err)
}

// answerUpload answers what became of an upload.
func answerUpload(ginContext *gin.Context, created bool, err error) {
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	switch {
	case err == nil && created:
		ginContext.Status(http.StatusCreated)
	case err == nil:
		ginContext.Status(http.StatusOK)
	case ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, io.ErrUnexpectedEOF):
		we.Err("blob.body_interrupted", errors.Join(err, context.Cause(ctx)))
		ginContext.Header("Retry-After", agentObjectsRetryAfter)
		ginContext.AbortWithStatus(http.StatusServiceUnavailable)
	case errors.Is(err, model.ErrNotFound):
		we.Err("blob.refused", err)
		writeRouteError(ginContext, livewire.NotFound())
	case errors.Is(err, model.ErrKeyRevoked):
		we.Err("blob.refused", err)
		writeRouteError(ginContext, auth.ErrUnauthenticated)
	case errors.Is(err, blobs.ErrMismatch):
		we.Err("blob.mismatch", err)
		ginContext.AbortWithStatus(http.StatusUnprocessableEntity)
	case errors.Is(err, model.ErrTooLarge):
		we.Err("blob.refused", err)
		ginContext.AbortWithStatus(http.StatusRequestEntityTooLarge)
	case errors.Is(err, model.ErrNoRoom):
		we.Err("blob.refused", err)
		ginContext.AbortWithStatus(http.StatusInsufficientStorage)
	default:
		writeRouteError(ginContext, err)
	}
}

// download serves a file of the run, or for HEAD its size alone. A file cut short of its length
// reads as failed to the client, which checks the hash besides.
func (c *AgentBlobsController) download(ginContext *gin.Context) {
	assigned, hash, ok := c.authorize(ginContext)
	if !ok {
		return
	}
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	file, size, err := c.blobs.Open(ctx, assigned, hash)
	switch {
	case errors.Is(err, model.ErrNotFound):
		writeRouteError(ginContext, livewire.NotFound())
		return
	case errors.Is(err, model.ErrCatchingUp):
		we.Err("blob.catching_up", err)
		ginContext.Header("Retry-After", refusedRetryAfter(err))
		ginContext.AbortWithStatus(http.StatusServiceUnavailable)
		return
	case err != nil:
		writeRouteError(ginContext, err)
		return
	}
	defer func() {
		if err := file.Close(); err != nil {
			we.Err("blob.close_error", err)
		}
	}()
	header := ginContext.Writer.Header()
	header.Set("Content-Type", "application/octet-stream")
	header.Set("Content-Length", strconv.FormatInt(size, 10))
	ginContext.Status(http.StatusOK)
	if ginContext.Request.Method == http.MethodHead {
		return
	}
	connection := http.NewResponseController(ginContext.Writer)
	deadline := newStallDeadline(c.stall, connection.SetWriteDeadline, we)
	stop := atContextsEnd(ctx, deadline.end)
	defer stop()
	sent := &countingWriter{writer: deadlineWriter{writer: ginContext.Writer, deadline: deadline}}
	// Only the Reader of the file, so the copy goes through the buffer and its deadlines.
	_, err = io.CopyBuffer(sent, struct{ io.Reader }{file}, make([]byte, agentBlobBuffer))
	we.Int64("blob.sent_bytes", sent.count)
	if err != nil {
		we.Failure(errors.Join(err, context.Cause(ctx)))
		panic(http.ErrAbortHandler)
	}
}

// authorize checks the request's hash, assignment and credentials, and answers what it refuses.
func (c *AgentBlobsController) authorize(ginContext *gin.Context) (service.AssignedRun, string, bool) {
	hash := ginContext.Param("sha256")
	assignment, err := uuid.Parse(ginContext.Query("assignment"))
	if !model.IsSHA256(hash) || err != nil {
		writeRouteError(ginContext, livewire.NotFound())
		return service.AssignedRun{}, "", false
	}
	user, key, present := ginContext.Request.BasicAuth()
	if !present || user != agentObjectsUser {
		writeRouteError(ginContext, auth.ErrUnauthenticated)
		return service.AssignedRun{}, "", false
	}
	assigned, err := c.blobs.Authorize(ginContext.Request.Context(), key, assignment)
	switch {
	case errors.Is(err, model.ErrNotFound):
		writeRouteError(ginContext, livewire.NotFound())
	case errors.Is(err, model.ErrKeyUnread):
		comeAgain(ginContext, err)
	case err != nil:
		writeRouteError(ginContext, err)
	default:
		return assigned, hash, true
	}
	return service.AssignedRun{}, "", false
}

// stallDeadline moves a connection's deadline ahead with every step of a transfer, until end,
// after which it stays in the past.
type stallDeadline struct {
	stall time.Duration
	set   func(time.Time) error
	event *wideevent.Event
	mutex sync.Mutex
	ended bool
}

func newStallDeadline(stall time.Duration, set func(time.Time) error, event *wideevent.Event) *stallDeadline {
	return &stallDeadline{stall: stall, set: set, event: event}
}

func (d *stallDeadline) extend() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.ended {
		return
	}
	if err := d.set(time.Now().Add(d.stall)); err != nil {
		d.event.Err("blob.deadline_error", err)
	}
}

func (d *stallDeadline) end() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.ended = true
	if err := d.set(time.Now()); err != nil {
		d.event.Err("blob.deadline_error", err)
	}
}

// deadlineReader gives every read the stall's time.
type deadlineReader struct {
	reader   io.Reader
	deadline *stallDeadline
}

func (r deadlineReader) Read(data []byte) (int, error) {
	r.deadline.extend()
	return r.reader.Read(data)
}

// deadlineWriter gives every write the stall's time.
type deadlineWriter struct {
	writer   io.Writer
	deadline *stallDeadline
}

func (w deadlineWriter) Write(data []byte) (int, error) {
	w.deadline.extend()
	return w.writer.Write(data)
}
