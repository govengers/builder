package controller

import (
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/service"
)

// WebhookRoute is the origins' webhook (B112): outside the API key's middleware, verified by its
// signature.
const WebhookRoute = "/api/v1/hooks/projects/:project/origin"

// A delivery's body over 1 MiB must arrive at this rate after its first mebibyte, so that a slow
// sender holds its spool file for seconds, not for the server's whole read timeout (B112).
const (
	webhookMinimumRate  = 512 << 10 // bytes per second
	webhookRateGrace    = 2 * time.Second
	webhookMemoryPrefix = 1 << 20
)

// WebhookController takes the origins' deliveries.
type WebhookController struct {
	webhooks *service.WebhookService
}

// WebhookControllerOptions configures the WebhookController; WebhookService is required.
type WebhookControllerOptions struct {
	WebhookService *service.WebhookService
}

// NewWebhookController checks the options.
func NewWebhookController(options *WebhookControllerOptions) (*WebhookController, error) {
	if options == nil || options.WebhookService == nil {
		return nil, errors.New("controller: WebhookControllerOptions needs the WebhookService")
	}
	return &WebhookController{webhooks: options.WebhookService}, nil
}

// Register adds the webhook's route, outside the API key's middleware (EVT-004).
func (c *WebhookController) Register(router gin.IRouter) {
	router.POST(WebhookRoute, c.receive)
}

// receive answers every failure of authentication 401, an unknown project and a project without a
// mirror included, after the same work; a body over 25 MiB 413; a leader still loading its targets
// 503, as a standby's router does; a delivery that asks for nothing 204; one taken or seen before
// 202 (B112).
func (c *WebhookController) receive(ginContext *gin.Context) {
	we := wideevent.FromContext(ginContext.Request.Context())
	body := &rateReader{
		reader: http.MaxBytesReader(ginContext.Writer, ginContext.Request.Body, service.MaximumWebhookBytes),
		began:  time.Now(),
	}
	outcome, err := c.webhooks.Receive(ginContext.Request.Header, ginContext.Param("project"), body)
	we.String("webhook.outcome", string(outcome)).Int64("webhook.body_bytes", body.read)
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		ginContext.AbortWithStatus(http.StatusRequestEntityTooLarge)
	case errors.Is(err, errTooSlow):
		we.Err("webhook.error", err)
		panic(http.ErrAbortHandler) // the slow sender loses its connection
	case err != nil:
		we.Failure(err)
		ginContext.AbortWithStatus(http.StatusInternalServerError)
	case outcome == service.WebhookNotLeader:
		ginContext.AbortWithStatus(http.StatusServiceUnavailable)
	case outcome == service.WebhookUnauthenticated:
		ginContext.AbortWithStatus(http.StatusUnauthorized)
	case outcome == service.WebhookIgnored:
		ginContext.Status(http.StatusNoContent)
	default:
		ginContext.Status(http.StatusAccepted)
	}
}

var errTooSlow = errors.New("the delivery arrives slower than the webhook's minimum rate")

// rateReader fails a body that, past its first mebibyte, arrives slower than the minimum rate.
type rateReader struct {
	reader io.Reader
	began  time.Time
	read   int64
}

func (r *rateReader) Read(buffer []byte) (int, error) {
	count, err := r.reader.Read(buffer)
	r.read += int64(count)
	if beyond := r.read - webhookMemoryPrefix; beyond > 0 {
		allowed := webhookRateGrace + time.Duration(beyond*int64(time.Second)/webhookMinimumRate)
		if time.Since(r.began) > allowed {
			return count, errTooSlow
		}
	}
	return count, err
}
