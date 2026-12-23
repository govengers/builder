package controller

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/govengers/auth"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// The two routes an agent on another host fetches a project's objects from (design B134), git's
// smart HTTP protocol for upload-pack; :project is `<project id>.git`.
const (
	AgentObjectsAdvertiseRoute = "/api/v1/agents/objects/:project/info/refs"
	AgentObjectsUploadRoute    = "/api/v1/agents/objects/:project/git-upload-pack"
)

const (
	uploadPackService                 = "git-upload-pack"
	uploadPackAdvertisementType       = "application/x-git-upload-pack-advertisement"
	uploadPackRequestType             = "application/x-git-upload-pack-request"
	uploadPackResultType              = "application/x-git-upload-pack-result"
	agentObjectsUser                  = "agent"
	agentObjectsRetryAfter            = "5"
	agentObjectsProtocolVersionHeader = "Git-Protocol"
)

const (
	// agentObjectsDuration bounds one request and its answer: the server's own read and write
	// timeouts are for API requests, a pack on a slow network takes longer.
	agentObjectsDuration = 10 * time.Minute
	// agentObjectsRequestBytes bounds a request, decompressed. A fetch names the agent's store's
	// shallow commits, one line of 48 bytes each, which grow until a prune: 8 MiB are 170 000.
	agentObjectsRequestBytes = 8 << 20
)

// AgentObjectsController serves AgentObjects over the two routes, authenticated by HTTP basic
// authentication of the user `agent` with the agent key, outside the API key's middleware.
type AgentObjectsController struct {
	objects *service.AgentObjects
}

// NewAgentObjectsController checks the objects.
func NewAgentObjectsController(objects *service.AgentObjects) (*AgentObjectsController, error) {
	if objects == nil {
		return nil, errors.New("controller: the AgentObjects are required")
	}
	return &AgentObjectsController{objects: objects}, nil
}

// Register adds the two routes to the router, outside the API key's middleware.
func (c *AgentObjectsController) Register(router gin.IRouter) {
	router.GET(AgentObjectsAdvertiseRoute, c.advertise)
	router.POST(AgentObjectsUploadRoute, c.upload)
}

func (c *AgentObjectsController) advertise(ginContext *gin.Context) {
	if ginContext.Query("service") != uploadPackService {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	project, ok := c.authorize(ginContext)
	if !ok {
		return
	}
	c.answer(ginContext, uploadPackAdvertisementType, func(ctx context.Context, output io.Writer) error {
		return c.objects.Advertise(ctx, project, output)
	})
}

func (c *AgentObjectsController) upload(ginContext *gin.Context) {
	if ginContext.ContentType() != uploadPackRequestType {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	project, ok := c.authorize(ginContext)
	if !ok {
		return
	}
	body, ok := readUploadRequest(ginContext)
	if !ok {
		return
	}
	c.answer(ginContext, uploadPackResultType, func(ctx context.Context, output io.Writer) error {
		return c.objects.Upload(ctx, project, bytes.NewReader(body), output)
	})
}

// authorize checks the request's project, credentials and protocol version, extends the
// connection's deadlines, and answers what it refuses.
func (c *AgentObjectsController) authorize(ginContext *gin.Context) (uuid.UUID, bool) {
	name, isRepository := strings.CutSuffix(ginContext.Param("project"), ".git")
	project, err := uuid.Parse(name)
	if !isRepository || err != nil || project.String() != name {
		writeRouteError(ginContext, livewire.NotFound())
		return uuid.Nil, false
	}
	user, key, present := ginContext.Request.BasicAuth()
	if !present || user != agentObjectsUser {
		writeRouteError(ginContext, auth.ErrUnauthenticated)
		return uuid.Nil, false
	}
	_, err = c.objects.Authorize(ginContext.Request.Context(), key, project)
	switch {
	case errors.Is(err, model.ErrNotFound):
		writeRouteError(ginContext, livewire.NotFound())
		return uuid.Nil, false
	case err != nil:
		writeRouteError(ginContext, err)
		return uuid.Nil, false
	}
	// A version 0 advertisement lists every ref, so version 2 is required.
	if ginContext.GetHeader(agentObjectsProtocolVersionHeader) != "version=2" {
		writeRouteError(ginContext, livewire.Invalid(map[string]string{agentObjectsProtocolVersionHeader: "version=2"}))
		return uuid.Nil, false
	}
	controller := http.NewResponseController(ginContext.Writer)
	deadline := time.Now().Add(agentObjectsDuration)
	if err := errors.Join(controller.SetReadDeadline(deadline), controller.SetWriteDeadline(deadline)); err != nil {
		wideevent.FromContext(ginContext.Request.Context()).Err("objects.deadline_error", err)
	}
	return project, true
}

// readUploadRequest reads the whole request, gzip or not, within agentObjectsRequestBytes, before
// git starts: upload-pack reads its request to the end before it answers anyway.
func readUploadRequest(ginContext *gin.Context) ([]byte, bool) {
	source := io.Reader(http.MaxBytesReader(ginContext.Writer, ginContext.Request.Body, agentObjectsRequestBytes))
	var err error
	if ginContext.GetHeader("Content-Encoding") == "gzip" {
		source, err = gzip.NewReader(source)
	}
	var body []byte
	if err == nil {
		body, err = io.ReadAll(io.LimitReader(source, agentObjectsRequestBytes+1))
	}
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge) || err == nil && len(body) > agentObjectsRequestBytes:
		ginContext.AbortWithStatus(http.StatusRequestEntityTooLarge)
		return nil, false
	case err != nil:
		wideevent.FromContext(ginContext.Request.Context()).Err("objects.body_error", err)
		writeRouteError(ginContext, livewire.Invalid(map[string]string{"body": "the request could not be read"}))
		return nil, false
	}
	return body, true
}

// answer streams what serve writes. A failure after the first byte aborts the connection: an
// answer that ended well would read as complete, and git's failure as final.
func (c *AgentObjectsController) answer(ginContext *gin.Context, contentType string, serve func(ctx context.Context, output io.Writer) error) {
	header := ginContext.Writer.Header()
	header.Set("Content-Type", contentType)
	header.Set("Cache-Control", "no-cache")
	ginContext.Status(http.StatusOK)
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	sent := &countingWriter{writer: flushingWriter{ginContext.Writer}}
	err := serve(ctx, sent)
	we.Int64("objects.sent_bytes", sent.count)
	switch {
	case err == nil:
		return
	case sent.count > 0:
		we.Failure(err)
		panic(http.ErrAbortHandler)
	case errors.Is(err, model.ErrObjectsCollected):
		we.Err("objects.collected", err)
		header.Set("Retry-After", agentObjectsRetryAfter)
		header.Del("Content-Type")
		ginContext.AbortWithStatus(http.StatusServiceUnavailable)
	default:
		header.Del("Content-Type")
		writeRouteError(ginContext, err)
	}
}
