package controller

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/govengers/auth"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/service"
)

// The two routes of the git remote (B64); every other path under /git answers 404 through the
// router's NoRoute.
const (
	GitAdvertiseRoute = "/git/:repository/info/refs"
	GitReceiveRoute   = "/git/:repository/git-receive-pack"
)

// The content types of git's smart HTTP protocol for receive-pack (gitprotocol-http).
const (
	receivePackService       = "git-receive-pack"
	advertisementContentType = "application/x-git-receive-pack-advertisement"
	requestContentType       = "application/x-git-receive-pack-request"
	resultContentType        = "application/x-git-receive-pack-result"
)

// pushDuration bounds one push, its upload included: the server's read and write timeouts are
// for API requests, a pack of 500 MiB takes longer.
const pushDuration = service.PushDuration

// GitController serves the git remote (B10, B64): discovery and receive-pack for the push of a
// run, authenticated by the run id and push token of HTTP basic authentication, outside the
// API key's middleware.
type GitController struct {
	intake       *service.IntakeService
	maximumBytes int64
}

// GitControllerOptions configures the GitController; IntakeService is required and
// MaximumPackBytes positive.
type GitControllerOptions struct {
	IntakeService    *service.IntakeService
	MaximumPackBytes int64
}

// NewGitController checks the options.
func NewGitController(options *GitControllerOptions) (*GitController, error) {
	if options == nil || options.IntakeService == nil || options.MaximumPackBytes < 1 {
		return nil, errors.New("controller: GitControllerOptions needs the IntakeService and a positive MaximumPackBytes")
	}
	// A request carries the pack and the commands before it.
	const commandBytes = 1 << 20
	return &GitController{intake: options.IntakeService, maximumBytes: options.MaximumPackBytes + commandBytes}, nil
}

// Register adds the two routes to the router, outside the API key's middleware.
func (c *GitController) Register(router gin.IRouter) {
	router.GET(GitAdvertiseRoute, c.advertise)
	router.POST(GitReceiveRoute, c.receive)
}

func (c *GitController) advertise(ginContext *gin.Context) {
	if ginContext.Query("service") != receivePackService {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	push, ok := c.authenticate(ginContext, false)
	if !ok {
		return
	}
	header := ginContext.Writer.Header()
	header.Set("Content-Type", advertisementContentType)
	header.Set("Cache-Control", "no-cache")
	ginContext.Status(http.StatusOK)
	ctx := ginContext.Request.Context()
	if err := c.intake.Advertise(ctx, push, ginContext.Writer); err != nil {
		wideevent.FromContext(ctx).Failure(err)
	}
}

func (c *GitController) receive(ginContext *gin.Context) {
	if ginContext.ContentType() != requestContentType {
		writeRouteError(ginContext, livewire.NotFound())
		return
	}
	push, ok := c.authenticate(ginContext, true)
	if !ok {
		return
	}
	defer c.intake.Done(push) // the push's registration against its run's deadline
	ctx := ginContext.Request.Context()
	we := wideevent.FromContext(ctx)
	controller := http.NewResponseController(ginContext.Writer)
	// receive-pack reads the whole request before it reports; full duplex keeps the body
	// readable once the report starts. A failure leaves the server's own bounds in place.
	// The push's own budget bounds the connection: a stalled client's body read ends with it, so
	// receive-pack and the run's admission are released (B66).
	budget := push.Began.Add(pushDuration)
	if err := errors.Join(controller.EnableFullDuplex(), controller.SetReadDeadline(budget), controller.SetWriteDeadline(budget)); err != nil {
		we.Err("git.deadline_error", err)
	}
	// A push whose work ends while its client is silent ends the body's read at once: the read
	// that copies the body into receive-pack would otherwise hold the receive, its hold of the
	// objects and its refs lock until the client sends more or the budget's deadline.
	interrupter := newBodyInterrupter(controller, we)
	defer interrupter.disarm() // no deadline after the handler: the connection may serve another request
	push.InterruptInput = interrupter.interrupt
	body := &countingReader{reader: http.MaxBytesReader(ginContext.Writer, ginContext.Request.Body, c.maximumBytes)}
	input := io.Reader(body)
	if ginContext.GetHeader("Content-Encoding") == "gzip" {
		// The gzip header is read with the body's first read, by receive-pack once the push holds
		// the repository: a push a collection's window refuses reads no byte (B117).
		input = &lazyGzip{source: body}
	}
	header := ginContext.Writer.Header()
	header.Set("Content-Type", resultContentType)
	header.Set("Cache-Control", "no-cache")
	ginContext.Status(http.StatusOK)
	// Every write goes out at once: receive-pack's keepalives, sent while it checks the pack and
	// runs the hook, are what keeps a client's stall bound from ending a push that is being
	// worked on (docs/cli.md); a buffer would hold them back.
	err := c.intake.Receive(ctx, push, input, flushingWriter{ginContext.Writer})
	we.Int64("git.request_bytes", body.count)
	var maintenance *model.MaintenanceError
	switch {
	case errors.As(err, &maintenance) && !ginContext.Writer.Written():
		writeMaintenance(ginContext, maintenance.Until)
	case errors.Is(err, model.ErrInvalid) && !ginContext.Writer.Written():
		we.Err("git.body_error", err)
		writeRouteError(ginContext, livewire.Invalid(map[string]string{"body": "a gzip stream"}))
	case err != nil:
		we.Failure(err)
	}
}

// MaintenanceUntilHeader names, on a push refused by an object collection's window, that window's
// end at the latest (B117).
const MaintenanceUntilHeader = "Builder-Maintenance-Until"

// writeMaintenance answers a push refused by a collection's window before receive-pack read a
// byte: 503 with Retry-After and the window's end (B117). The status set before the receive is
// not sent yet: gin sends it with the first byte.
func writeMaintenance(ginContext *gin.Context, until time.Time) {
	header := ginContext.Writer.Header()
	header.Set("Content-Type", "text/plain; charset=utf-8")
	header.Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(time.Until(until).Seconds())))))
	header.Set(MaintenanceUntilHeader, until.UTC().Format(time.RFC3339))
	ginContext.String(http.StatusServiceUnavailable, "%s\n", (&model.MaintenanceError{Until: until}).Error())
}

// authenticate checks the push's basic authentication and answers 404 for a path that names
// no project's repository, 401 for wrong credentials.
func (c *GitController) authenticate(ginContext *gin.Context, forPush bool) (service.Push, bool) {
	repository := ginContext.Param("repository")
	project, isRepository := strings.CutSuffix(repository, ".git")
	if !isRepository || project == "" {
		writeRouteError(ginContext, livewire.NotFound())
		return service.Push{}, false
	}
	user, token, present := ginContext.Request.BasicAuth()
	if !present {
		writeRouteError(ginContext, auth.ErrUnauthenticated)
		return service.Push{}, false
	}
	push, err := c.intake.Authenticate(ginContext.Request.Context(), project, user, token, forPush)
	switch {
	case errors.Is(err, model.ErrNotFound):
		writeRouteError(ginContext, livewire.NotFound())
	case err != nil:
		writeRouteError(ginContext, err)
	default:
		return push, true
	}
	return service.Push{}, false
}

// writeRouteError answers the API's error body for a route outside livewire's; a 401 names the
// basic scheme git answers with credentials.
func writeRouteError(ginContext *gin.Context, err error) {
	status, body := livewire.ResponseFor(responseError(err))
	if status == http.StatusUnauthorized {
		ginContext.Header("WWW-Authenticate", `Basic realm="builder", charset="UTF-8"`)
	}
	if status >= http.StatusInternalServerError {
		wideevent.FromContext(ginContext.Request.Context()).Failure(err)
	}
	ginContext.AbortWithStatusJSON(status, body)
}

// flushingWriter sends every write to the client as it is written.
type flushingWriter struct{ writer gin.ResponseWriter }

func (f flushingWriter) Write(data []byte) (int, error) {
	written, err := f.writer.Write(data)
	if err == nil {
		f.writer.Flush()
	}
	return written, err
}

// lazyGzip decompresses source once its header is read (service.HeaderReader), by the intake once
// the push holds the repository: until then no byte of it is read.
type lazyGzip struct {
	source  io.Reader
	decoder *gzip.Reader
}

// ReadHeader reads the gzip header: an error for a source that is no gzip stream.
func (l *lazyGzip) ReadHeader() error {
	if l.decoder != nil {
		return nil
	}
	decoder, err := gzip.NewReader(l.source)
	if err != nil {
		return fmt.Errorf("the request body is no gzip stream: %w", err)
	}
	l.decoder = decoder
	return nil
}

func (l *lazyGzip) Read(data []byte) (int, error) {
	if err := l.ReadHeader(); err != nil {
		return 0, err
	}
	return l.decoder.Read(data)
}

// countingReader counts the bytes read through it, for the push's wide event.
type countingReader struct {
	reader io.Reader
	count  int64
}

func (c *countingReader) Read(data []byte) (int, error) {
	read, err := c.reader.Read(data)
	c.count += int64(read)
	return read, err
}
