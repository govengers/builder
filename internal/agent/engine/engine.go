// Package engine is the agent's client of the container runtime's Engine API (design B80): the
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
	"strconv"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/events"
	"github.com/moby/moby/client"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
)

// AgentLabel names the agent instance that made a container (B90): the agent watches only its
// own.
const AgentLabel = "builder.agent"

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

// Options are the client's dependencies; every field is required. Socket is the runtime's unix
// socket (DOCKER_SOCKET); Instance the agent's instance, whose containers' events go to
// ContainerEvent, which must return at once. Opened is told every time the event stream opened:
// reopened when a stream that had run ended before, so events of the gap may be lost and the agent
// lists its containers again (B88).
type Options struct {
	Socket         string
	Instance       string
	Registerer     prometheus.Registerer
	Namespace      string
	ContainerEvent func(event events.Message)
	Opened         func(reopened bool)
}

// Engine is the agent's Engine API client.
type Engine struct {
	client         *client.Client
	instance       string
	containerEvent func(event events.Message)
	opened         func(reopened bool)
	metrics        *metrics
}

// New checks the options and builds the client; it dials nothing yet.
func New(options *Options) (*Engine, error) {
	if options == nil || options.Socket == "" || options.Instance == "" || options.Registerer == nil || options.ContainerEvent == nil ||
		options.Opened == nil {
		return nil, errors.New("engine: the Socket, the Instance, the Registerer, ContainerEvent and Opened are required")
	}
	metrics, err := newMetrics(options.Registerer, options.Namespace)
	if err != nil {
		return nil, err
	}
	engineClient, err := client.New(client.WithHost("unix://" + options.Socket)) // the API version negotiated, the client's default
	if err != nil {
		return nil, fmt.Errorf("engine: %w", err)
	}
	return &Engine{
		client: engineClient, instance: options.Instance, containerEvent: options.ContainerEvent, opened: options.Opened, metrics: metrics,
	}, nil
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

// Watch runs the one event stream until ctx ends, handing the events of the agent's own
// containers to ContainerEvent. A stream is opened from a time taken before its opening, so the
// daemon replays what came between (a duplicate is harmless). One that ends is opened again after
// a wait that doubles from reopenFirst to reopenCap, reset only by a stream that ran for
// steadyAfter (RES-003), so a daemon or proxy that ends every stream at once is no hot loop.
func (e *Engine) Watch(ctx context.Context) error {
	wait := reopenFirst
	ran := false // a stream opened before: the next opening is a reopening
	for {
		opened, steady := e.stream(ctx, ran)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if opened {
			ran = true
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
// until it ends; it answers whether it opened and whether it ran for steadyAfter.
func (e *Engine) stream(ctx context.Context, reopened bool) (bool, bool) {
	streaming, cancel := context.WithCancel(ctx)
	defer cancel()
	since := time.Now()
	began := since
	filters := client.Filters{}.Add("type", string(events.ContainerEventType)).Add("label", AgentLabel+"="+e.instance)
	opening := time.AfterFunc(callTimeout, cancel) // Events returns once the response's header came
	result := e.client.Events(streaming, client.EventsListOptions{Since: timestamp(since), Filters: filters})
	if !opening.Stop() {
		e.metrics.observe(callEvents, began, context.DeadlineExceeded)
		return false, false
	}
	select {
	case err := <-result.Err:
		e.metrics.observe(callEvents, began, err)
		return false, false
	default:
	}
	e.metrics.observe(callEvents, began, nil)
	e.opened(reopened)
	for {
		select {
		case message := <-result.Messages:
			if message.Type == events.ContainerEventType && message.Actor.Attributes[AgentLabel] == e.instance {
				e.containerEvent(message)
			}
		case <-result.Err: //nolint:errcheck // any end (EOF, a daemon restart, a decode error) is a reopening, counted by restarts
			return true, time.Since(began) >= steadyAfter
		}
	}
}

// timestamp is t as the Engine API's since and until read it: seconds and nanoseconds.
func timestamp(t time.Time) string {
	return strconv.FormatInt(t.Unix(), 10) + "." + fmt.Sprintf("%09d", t.Nanosecond())
}
