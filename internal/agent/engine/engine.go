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
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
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

// callTimeout bounds one call (RES-001): a ping, an inspection, the opening of the event stream
// (to its response's header).
const callTimeout = 10 * time.Second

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
	metrics  *containers.Metrics
	// startTimeout is startTimeout's value; the tests shorten it.
	startTimeout time.Duration
	// volumes holds, by an image's id, the paths it declares volumes at, as its lookup read them.
	volumes sync.Map
}

var _ containers.Runtime = (*Engine)(nil)

// New checks the options and builds the client; it dials nothing yet.
func New(options *Options) (*Engine, error) {
	if options == nil || options.Socket == "" || options.Instance == "" || options.Registerer == nil {
		return nil, errors.New("engine: the Socket, the Instance and the Registerer are required")
	}
	metrics, err := containers.NewMetrics(options.Registerer, options.Namespace, append([]string{callPing, callImageInspect, callImagePull, callEvents}, sandboxCalls...))
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	// The API version negotiated, the client's default; the hook tells the event stream that its
	// response's header came, so an opening is told apart from the stream's end.
	engineClient, err := client.New(client.WithHost("unix://"+options.Socket), client.WithHTTPResponseHook(noticeHeader))
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	return &Engine{client: engineClient, instance: options.Instance, login: options.Login, metrics: metrics, startTimeout: startTimeout}, nil
}

// Close releases the client's connections.
func (e *Engine) Close() error { return e.client.Close() }

// Ping asks the runtime whether it answers: a readiness check of the agent (B101).
func (e *Engine) Ping(ctx context.Context) error {
	calling, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	began := time.Now()
	_, err := e.client.Ping(calling, client.PingOptions{NegotiateAPIVersion: true})
	e.metrics.Observe(callPing, began, err)
	if err != nil {
		return fmt.Errorf("the container runtime does not answer: %w", err)
	}
	return nil
}

// Digest answers the digest of the image the runtime holds under reference now: the image's id
// as its inspection names it (B74's key, the field the server's M1 executor reads too), read at
// each lookup within callTimeout; model.ErrImageMissing when the runtime holds no image under it.
func (e *Engine) Digest(ctx context.Context, reference string) (string, error) {
	id, _, err := e.lookUp(ctx, reference)
	return id, err
}

// lookUp is Digest, and answers the paths the image declares volumes at, kept for its creations.
func (e *Engine) lookUp(ctx context.Context, reference string) (string, []string, error) {
	calling, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	began := time.Now()
	inspected, err := e.client.ImageInspect(calling, reference)
	missing := err != nil && cerrdefs.IsNotFound(err)
	if missing {
		e.metrics.Observe(callImageInspect, began, nil) // a missing image is an answer, not a failed call
		return "", nil, fmt.Errorf("image %s: %w", reference, model.ErrImageMissing)
	}
	e.metrics.Observe(callImageInspect, began, err)
	if err != nil {
		return "", nil, fmt.Errorf("inspect image %s: %w", reference, err)
	}
	var declared []string
	if inspected.Config != nil {
		declared = slices.Sorted(maps.Keys(inspected.Config.Volumes))
	}
	e.volumes.Store(inspected.ID, declared)
	return inspected.ID, declared, nil
}

// Watch runs the one event stream until ctx ends, telling the die and oom events of the agent's
// own containers, and ActivityMissed each time it opened. A stream is opened from a time taken before
// its opening, so the daemon replays what came between (a duplicate is harmless). One that ends is
// opened again (containers.KeepOpen).
func (e *Engine) Watch(ctx context.Context, tell func(containers.Event)) error {
	return containers.KeepOpen(ctx, e.metrics, func(ctx context.Context) time.Time { return e.stream(ctx, tell) })
}

// stream opens the event stream once, within callTimeout to its response's header, and reads it
// until it ends; it answers when it opened (its header came with 200, even if the stream ended
// right after), zero when it did not.
func (e *Engine) stream(ctx context.Context, tell func(containers.Event)) time.Time {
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
		e.metrics.Observe(callEvents, since, err)
		return time.Time{}
	}
	e.metrics.Observe(callEvents, since, nil)
	openedAt := time.Now()
	tell(containers.Event{Kind: containers.ActivityMissed})
	for {
		select {
		case message := <-result.Messages:
			if event, ok := e.event(message); ok {
				tell(event)
			}
		case <-result.Err: //nolint:errcheck // any end (EOF, a daemon restart, a decode error) is a reopening, counted by restarts
			return openedAt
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
