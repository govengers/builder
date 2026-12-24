package controller

import (
	"compress/gzip"
	"context"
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
	err := c.intake.Advertise(ctx, push, ginContext.Writer)
	var maintenance *model.MaintenanceError
	switch {
	case err == nil:
	case errors.As(err, &maintenance) && !ginContext.Writer.Written():
		writeMaintenance(ginContext, maintenance.Until)
	case ginContext.Writer.Written():
		wideevent.FromContext(ctx).Failure(err)
		cutAnswered(ginContext)
	case !c.intake.KeepsPushes(): // without standbys as ever
		wideevent.FromContext(ctx).Failure(err)
	default:
		c.writeDiscoveryError(ginContext, err)
	}
}

// writeDiscoveryError answers a discovery that failed on a server with standbys: an internal
// failure with 503, not 500, since the client tries a 500 three times and then cancels its run,
// and a 503 it waits out. What is refused stays 401.
func (c *GitController) writeDiscoveryError(ginContext *gin.Context, err error) {
	if errors.Is(err, auth.ErrUnauthenticated) {
		writeRouteError(ginContext, err)
		return
	}
	wideevent.FromContext(ginContext.Request.Context()).Failure(err)
	ginContext.Header("Retry-After", "1")
	ginContext.Header("Content-Type", "text/plain; charset=utf-8")
	ginContext.Abort()
	ginContext.String(http.StatusServiceUnavailable, "the discovery failed, try again\n")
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
	interrupter, disarm := newBodyInterrupter(controller, we)
	defer disarm() // no deadline after the handler: the connection may serve another request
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
	err := c.takePush(ctx, ginContext, push, input)
	we.Int64("git.request_bytes", body.count)
	var maintenance *model.MaintenanceError
	switch {
	case errors.As(err, &maintenance) && !ginContext.Writer.Written():
		writeMaintenance(ginContext, maintenance.Until)
	case errors.Is(err, model.ErrInvalid) && !ginContext.Writer.Written():
		we.Err("git.body_error", err)
		writeRouteError(ginContext, livewire.Invalid(map[string]string{"body": "a gzip stream"}))
	case errors.Is(err, service.ErrReportCut):
		we.Failure(err)
		cutAnswered(ginContext)
	case err != nil:
		we.Failure(err)
	}
}

// cutAnswered cuts the connection of an answer that is half there: an advertisement or a report
// cut short and then ended in order leaves git push waiting for ever. Before the first byte there
// is nothing to cut.
func cutAnswered(ginContext *gin.Context) {
	if ginContext.Writer.Written() {
		panic(http.ErrAbortHandler)
	}
}

// takePush answers the push with receive-pack's report. With standbys the report waits until the
// push is taken and kept (B167), and a push that is not says why in its place; what cannot be
// said so ends the answer cut short, and is answered nil.
func (c *GitController) takePush(ctx context.Context, ginContext *gin.Context, push service.Push, input io.Reader) error {
	output := flushingWriter{ginContext.Writer}
	// Over HTTP/1.0 a cut answer looks like a whole one: such a push waits for its report too.
	if !c.intake.KeepsPushes() && ginContext.Request.ProtoAtLeast(1, 1) {
		err := c.intake.Receive(ctx, push, input, output)
		if errors.Is(err, service.ErrNotTaken) {
			wideevent.FromContext(ctx).Failure(err)
			cutShort(ginContext, err) // git may have its "ok": only a cut answer fails the push
			return nil
		}
		return err
	}
	report := &heldReport{to: output}
	err := c.intake.Receive(ctx, push, input, report)
	var maintenance *model.MaintenanceError
	switch {
	case err == nil:
		if err := report.release(); err != nil {
			wideevent.FromContext(ctx).Err("git.report_error", err)
		}
		return nil
	case errors.As(err, &maintenance), errors.Is(err, model.ErrInvalid):
		return err // refused before receive-pack said a word
	case errors.Is(err, service.ErrReportCut):
		// receive-pack died in its report: the push may be taken, so nothing can be said of it,
		// and the connection is cut.
	case report.refuse(notTaken(err)):
		wideevent.FromContext(ctx).Failure(err)
		return nil
	}
	wideevent.FromContext(ctx).Failure(err)
	cutShort(ginContext, err)
	return nil
}

// notTaken is what a push that is not taken is told.
func notTaken(err error) string {
	switch {
	case errors.Is(err, service.ErrNotKept):
		return "builder: the server could not store this push for its standbys" + model.PushAgain
	case errors.Is(err, service.ErrKeptOtherwise):
		return "builder: this run is kept with another commit, start a new run"
	}
	return "builder: the push was not taken" + model.PushAgain
}

// cutAnswerKey marks, on a request, an answer to be cut.
const cutAnswerKey = "builder.cut_answer"

// CutAnswers cuts the answer of a request whose handler asked for it, by closing the connection
// (http.ErrAbortHandler). It is mounted outside the request's wide event: a cut that is meant is
// no panic of the request's, and the event keeps why it failed.
func CutAnswers() gin.HandlerFunc {
	return func(ginContext *gin.Context) {
		ginContext.Next()
		if ginContext.GetBool(cutAnswerKey) {
			panic(http.ErrAbortHandler)
		}
	}
}

// cutShort ends the answer of a push that was not taken: its client must not count it as landed
// (B66), with standbys also because this server may be the only one that has it (B167). Where no
// side band can say so (heldReport, and every push without standbys), receive-pack's "ok" may be
// out already, so the connection is cut; git then reports a failure,
// over HTTP/1.1 and HTTP/2. Before the first byte a status says it.
func cutShort(ginContext *gin.Context, err error) {
	switch {
	case ginContext.Writer.Written():
		ginContext.Set(cutAnswerKey, true) // CutAnswers cuts it, behind the request's event
	case errors.Is(err, model.ErrConflict):
		writeRouteError(ginContext, err)
	default:
		ginContext.Writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
		ginContext.String(http.StatusServiceUnavailable, "the push was not taken, try again\n")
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
	case err != nil && !forPush && c.intake.KeepsPushes(): // a discovery
		c.writeDiscoveryError(ginContext, err)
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
