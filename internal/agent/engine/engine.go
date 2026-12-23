// Package engine is the agent's runtime (internal/agent/containers) on Docker's Engine API (design B80): the
// official Go client with the API version negotiated, never a command-line process per call. An
// image's digest is read fresh at each lookup (B91): the daemon drops the events of a slow
// subscriber without ending its stream, so a digest kept current by image events could never be
// proven current. The one event stream carries the events of the agent's own containers, by its
// label; since events can be dropped, every reopening is told, so the agent lists its containers
// again (B88). The server's M1 executor keeps internal/client/docker until W8g.
package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/events"
	"github.com/moby/moby/client"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/containers"
	"github.com/govengers/builder/internal/model"
)

// The calls the metrics name.
const (
	callPing         = "ping"
	callImageInspect = "image_inspect"
	callEvents       = "events"
)

// The bounds of the runtime's calls (RES-001) and of the event stream's reopening (RES-003).
const (
	// callTimeout bounds one call: a ping, an inspection, the opening of the event stream (to its
	// response's header).
	callTimeout = 10 * time.Second
	// reopenFirst and reopenCap bound the wait before the event stream opens again; a stream that
	// ran for steadyAfter resets it, a shorter one backs off like a failed opening.
	reopenFirst = 100 * time.Millisecond
	reopenCap   = 5 * time.Second
	steadyAfter = 30 * time.Second
)

// Options are the client's dependencies; every field but Login is required. Socket is the runtime's unix
// socket (DOCKER_SOCKET); Instance the agent's instance, whose containers it lists and watches.
type Options struct {
	Socket     string
	Instance   string
	Registerer prometheus.Registerer
	Namespace  string
	Login      Login
}

// Engine is the agent's Engine API client.
type Engine struct {
	client   *client.Client
	instance string
	login    Login
	metrics  *metrics
}

var _ containers.Runtime = (*Engine)(nil)

// New checks the options and builds the client; it dials nothing yet.
func New(options *Options) (*Engine, error) {
	if options == nil || options.Socket == "" || options.Instance == "" || options.Registerer == nil {
		return nil, errors.New("engine: the Socket, the Instance and the Registerer are required")
	}
	metrics, err := newMetrics(options.Registerer, options.Namespace)
	if err != nil {
		return nil, err
	}
	// The API version negotiated, the client's default; the hook tells the event stream that its
	// response's header came, so an opening is told apart from the stream's end.
	engineClient, err := client.New(client.WithHost("unix://"+options.Socket), client.WithHTTPResponseHook(noticeHeader))
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	return &Engine{client: engineClient, instance: options.Instance, login: options.Login, metrics: metrics}, nil
}

// Close releases the client's connections.
func (e *Engine) Close() error { return e.client.Close() }

// Ping asks the runtime whether it answers: a readiness check of the agent (B101).
func (e *Engine) Ping(ctx context.Context) error {
	calling, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	began := time.Now()
	_, err := e.client.Ping(calling, client.PingOptions{NegotiateAPIVersion: true})
	e.metrics.observe(callPing, began, err)
	if err != nil {
		return fmt.Errorf("the container runtime does not answer: %w", err)
	}
	return nil
}

// Digest answers the digest of the image the runtime holds under reference now: the image's id
// as its inspection names it (B74's key, the field the server's M1 executor reads too), read at
// each lookup within callTimeout; model.ErrImageMissing when the runtime holds no image under it.
func (e *Engine) Digest(ctx context.Context, reference string) (string, error) {
	calling, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	began := time.Now()
	inspected, err := e.client.ImageInspect(calling, reference)
	missing := err != nil && cerrdefs.IsNotFound(err)
	if missing {
		e.metrics.observe(callImageInspect, began, nil) // a missing image is an answer, not a failed call
		return "", fmt.Errorf("image %s: %w", reference, model.ErrImageMissing)
	}
	e.metrics.observe(callImageInspect, began, err)
	if err != nil {
		return "", fmt.Errorf("inspect image %s: %w", reference, err)
	}
	return inspected.ID, nil
}

// Watch runs the one event stream until ctx ends, telling the die and oom events of the agent's
// own containers, and ActivityMissed each time it opened. A stream is opened from a time taken before its opening, so the
// daemon replays what came between (a duplicate is harmless). One that ends is opened again after
// a wait that doubles from reopenFirst to reopenCap, reset only by a stream that ran for
// steadyAfter (RES-003), so a daemon or proxy that ends every stream at once is no hot loop.
func (e *Engine) Watch(ctx context.Context, tell func(containers.Event)) error {
	wait := reopenFirst
	for {
		opened, steady := e.stream(ctx, tell)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if opened {
			e.metrics.restarts.Inc()
		}
		if steady {
			wait = reopenFirst
		}
		timer := time.NewTimer(wait + rand.N(wait/5+1)) //nolint:gosec // G404: jitter needs no cryptographic randomness
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		if !steady {
			wait = min(2*wait, reopenCap)
		}
	}
}

// stream opens the event stream once, within callTimeout to its response's header, and reads it
// until it ends; it answers whether it opened (its header came with 200, even if the stream ended
// right after) and whether it ran for steadyAfter from its opening.
func (e *Engine) stream(ctx context.Context, tell func(containers.Event)) (bool, bool) {
	streaming, cancel := context.WithCancel(ctx)
	defer cancel()
	header := make(chan struct{}, 1)
	streaming = context.WithValue(streaming, headerKey{}, func() {
		select {
		case header <- struct{}{}:
		default:
		}
	})
	since := time.Now()
	filters := client.Filters{}.Add("type", string(events.ContainerEventType)).Add("label", containers.AgentLabel+"="+e.instance)
	opening := time.AfterFunc(callTimeout, cancel) // Events returns once the response's header came
	result := e.client.Events(streaming, client.EventsListOptions{Since: timestamp(since), Filters: filters})
	opening.Stop()
	select {
	case <-header: // the hook ran before Events returned
	default:
		err := <-result.Err
		if streaming.Err() != nil && ctx.Err() == nil {
			err = fmt.Errorf("the event stream did not open within %s: %w", callTimeout, err)
		}
		e.metrics.observe(callEvents, since, err)
		return false, false
	}
	e.metrics.observe(callEvents, since, nil)
	openedAt := time.Now()
	tell(containers.Event{Kind: containers.ActivityMissed})
	for {
		select {
		case message := <-result.Messages:
			if event, ok := e.event(message); ok {
				tell(event)
			}
		case <-result.Err: //nolint:errcheck // any end (EOF, a daemon restart, a decode error) is a reopening, counted by restarts
			return true, time.Since(openedAt) >= steadyAfter
		}
	}
}

// event is what a message of the stream says of one of the agent's containers: its end or a kill
// for memory (B88); the stream's other actions are no evidence.
func (e *Engine) event(message events.Message) (containers.Event, bool) {
	if message.Type != events.ContainerEventType || message.Actor.Attributes[containers.AgentLabel] != e.instance {
		return containers.Event{}, false
	}
	switch message.Action { //nolint:exhaustive // see above
	case events.ActionDie:
		return containers.Event{Kind: containers.ContainerExited, Container: message.Actor.ID}, true
	case events.ActionOOM:
		return containers.Event{Kind: containers.MemoryKill, Container: message.Actor.ID}, true
	}
	return containers.Event{}, false
}

// headerKey carries, in an event stream's request, what tells the stream its header came.
type headerKey struct{}

// noticeHeader is the client's response hook: a response with 200 to the event stream's request
// tells it (not the version negotiation's ping, which may run in the same context).
func noticeHeader(response *http.Response) {
	if response.StatusCode != http.StatusOK || response.Request == nil || !strings.HasSuffix(response.Request.URL.Path, "/events") {
		return
	}
	if notice, found := response.Request.Context().Value(headerKey{}).(func()); found {
		notice()
	}
}

// timestamp is t as the Engine API's since and until read it: seconds and nanoseconds.
func timestamp(t time.Time) string {
	return strconv.FormatInt(t.Unix(), 10) + "." + fmt.Sprintf("%09d", t.Nanosecond())
}
