// Package engine is the agent's client of the container runtime's Engine API (design B80): the
// official Go client with the API version negotiated, never a command-line process per call. It
// keeps the digest of every image reference the agent uses, read once and then kept current by
// the image events of its one event stream (B91), which also carries the events of the agent's
// own containers. The server's M1 executor keeps internal/client/docker until W8g.
package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/moby/moby/api/types/events"
	"github.com/moby/moby/client"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
)

// InstanceLabel names the agent instance that made a container (B82, B90): the agent watches
// only its own. Its key is the one M1's executor labels with.
const InstanceLabel = "builder.instance"

// The calls the metrics name.
const (
	callPing         = "ping"
	callImageInspect = "image_inspect"
	callEvents       = "events"
)

// The bounds of the event stream's reopening after it ended.
const (
	reopenFirst = 100 * time.Millisecond
	reopenCap   = 5 * time.Second
)

// Options are the client's dependencies; every field is required but ContainerEvent. Socket is
// the runtime's unix socket (DOCKER_SOCKET); Instance the agent's instance, whose containers'
// events go to ContainerEvent, which must return at once. Opened is told every time the event
// stream (re)opens, the digests marked for reading again.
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

	mutex   sync.Mutex
	digests map[string]digest
	// stale counts the markings for reading again: a reading that began before one is held as
	// stale, since what it read may be what an event since changed.
	stale uint64
}

// digest is the digest the agent holds for one image reference: the image's id, empty while the
// runtime holds no image under the reference; current until the event stream reopened and it was
// not read again since.
type digest struct {
	id      string
	current bool
}

// New checks the options and builds the client; it dials nothing yet.
func New(options *Options) (*Engine, error) {
	if options == nil || options.Socket == "" || options.Instance == "" || options.Registerer == nil || options.Opened == nil {
		return nil, errors.New("engine: the Socket, the Instance, the Registerer and Opened are required")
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
		client: engineClient, instance: options.Instance, containerEvent: options.ContainerEvent, opened: options.Opened,
		metrics: metrics, digests: map[string]digest{},
	}, nil
}

// Close releases the client's connections.
func (e *Engine) Close() error { return e.client.Close() }

// Ping asks the runtime whether it answers: a readiness check of the agent (B101).
func (e *Engine) Ping(ctx context.Context) error {
	began := time.Now()
	_, err := e.client.Ping(ctx, client.PingOptions{NegotiateAPIVersion: true})
	e.metrics.observe(callPing, began, err)
	if err != nil {
		return fmt.Errorf("the container runtime does not answer: %w", err)
	}
	return nil
}

// Digest answers the digest the agent holds for reference, the image's id (as the runtime's
// image inspection names it, B74's key), reading it from the runtime only the first time and
// after the event stream reopened; model.ErrImageMissing when the runtime holds no image under
// it. No inspection per run (B91).
func (e *Engine) Digest(ctx context.Context, reference string) (string, error) {
	e.mutex.Lock()
	held, found := e.digests[reference]
	e.mutex.Unlock()
	if !found || !held.current {
		return e.read(ctx, reference)
	}
	return held.answer(reference)
}

// answer is the held digest of reference, or model.ErrImageMissing.
func (d digest) answer(reference string) (string, error) {
	if d.id == "" {
		return "", fmt.Errorf("image %s: %w", reference, model.ErrImageMissing)
	}
	return d.id, nil
}

// read inspects reference and holds what the runtime answered, a missing image among it.
func (e *Engine) read(ctx context.Context, reference string) (string, error) {
	e.mutex.Lock()
	marking := e.stale
	e.mutex.Unlock()
	began := time.Now()
	inspected, err := e.client.ImageInspect(ctx, reference)
	missing := errdefsNotFound(err)
	e.metrics.observe(callImageInspect, began, notFoundIsAnAnswer(err, missing))
	if err != nil && !missing {
		return "", fmt.Errorf("inspect image %s: %w", reference, err)
	}
	held := digest{}
	if !missing {
		held.id = inspected.ID
	}
	e.mutex.Lock()
	held.current = e.stale == marking
	e.digests[reference] = held
	e.mutex.Unlock()
	return held.answer(reference)
}

// Watch runs the one event stream until ctx ends: image events keep the digests current, the
// events of the agent's own containers go to ContainerEvent. A stream that ends (a daemon
// restart, lost events) is opened again at once, then with backoff while it keeps failing; every
// (re)opening marks the held digests for reading again before Opened is told, since events may
// have been lost meanwhile (B91).
func (e *Engine) Watch(ctx context.Context) error {
	wait := reopenFirst
	for opened := 0; ; opened++ {
		err := e.stream(ctx, opened > 0)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		e.metrics.restarts.Inc()
		if !errors.Is(err, errFailedToOpen) {
			wait = reopenFirst // it ran: open it again at once
			continue
		}
		timer := time.NewTimer(wait + rand.N(wait/5+1)) //nolint:gosec // G404: jitter needs no cryptographic randomness
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		wait = min(2*wait, reopenCap)
	}
}

// errFailedToOpen is a stream the runtime did not open.
var errFailedToOpen = errors.New("the event stream did not open")

// stream opens the event stream once and reads it until it ends.
func (e *Engine) stream(ctx context.Context, reopened bool) error {
	streaming, cancel := context.WithCancel(ctx)
	defer cancel()
	began := time.Now()
	filters := client.Filters{}.Add("type", string(events.ImageEventType), string(events.ContainerEventType))
	result := e.client.Events(streaming, client.EventsListOptions{Filters: filters})
	// Events answers once the runtime's response began, or with its error waiting: the stream is
	// open before any digest is read again, so no event of a reading is lost.
	select {
	case err := <-result.Err:
		e.metrics.observe(callEvents, began, err)
		return errors.Join(errFailedToOpen, err)
	default:
	}
	e.metrics.observe(callEvents, began, nil)
	e.markStale()
	e.opened(reopened)
	for {
		select {
		case message := <-result.Messages:
			e.handle(streaming, message)
		case err := <-result.Err:
			return err
		}
	}
}

// markStale marks every held digest for reading again.
func (e *Engine) markStale() {
	e.mutex.Lock()
	defer e.mutex.Unlock()
	e.stale++
	for reference, held := range e.digests {
		held.current = false
		e.digests[reference] = held
	}
}

// handle is one event: an image event reads every held digest again (they are few, image events
// rare, and an event does not always name the reference it changes); a container event of the
// agent's own goes to ContainerEvent.
func (e *Engine) handle(ctx context.Context, message events.Message) {
	switch message.Type {
	case events.ImageEventType:
		e.markStale()
		e.mutex.Lock()
		references := make([]string, 0, len(e.digests))
		for reference := range e.digests {
			references = append(references, reference)
		}
		e.mutex.Unlock()
		for _, reference := range references {
			_, _ = e.read(ctx, reference) // a failed read stays stale: the next Digest reads it
		}
	case events.ContainerEventType:
		if e.containerEvent != nil && message.Actor.Attributes[InstanceLabel] == e.instance {
			e.containerEvent(message)
		}
	default: // the stream asks for image and container events only
	}
}
