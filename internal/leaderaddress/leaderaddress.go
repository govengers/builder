// Package leaderaddress keeps the address of an installation's leader in a cluster (B164): the
// one EndpointSlice of a Service without a selector, which the leader alone writes, with its own
// address and, as an annotation, its epoch. A write goes under the resource version it read and
// never over a higher epoch or one it cannot read. A higher epoch, or this one naming another
// address or port, supersedes the publisher, so a late write of a former leader changes nothing.
package leaderaddress

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	// epochAnnotation holds the epoch of the leader a slice names.
	epochAnnotation = "builder.govengers.github.io/leader-epoch"
	// managedBy is the slice's managed-by label: no controller of the cluster touches it.
	managedBy = "builder.govengers.github.io"
	// serviceNameLabel binds a slice to its Service, managedByLabel names who writes it.
	serviceNameLabel = "kubernetes.io/service-name"
	managedByLabel   = "endpointslice.kubernetes.io/managed-by"
	// sliceSuffix makes the slice's name of the Service's.
	sliceSuffix = "-leader"

	// retryPause is the wait after a write that failed: clients reach no leader until it went.
	retryPause = time.Second
	// keepPause is the wait between looks at a slice that is as it should be.
	keepPause = 10 * time.Second
	// callBound is the longest one request to the API may take. Each has its own: a slow API must
	// still get the Service read, the slice read and the write, one after the other.
	callBound = 10 * time.Second
	// sayInterval is how often an unchanged failure is said again.
	sayInterval = time.Minute
)

// ErrSuperseded is a slice that names a leader of a higher epoch, or of this server's epoch and
// another address or port: this server has lost its leadership, and a higher epoch writes. A
// database restored to an earlier state leaves such a slice too; an operator deletes it then,
// while no server runs.
var ErrSuperseded = errors.New("leaderaddress: the slice names another leader")

// Options configure New.
type Options struct {
	API       *API
	Namespace string
	// Service is the name of the Service without a selector that the clients use.
	Service string
	// Address and Port are where this server's API listens, as the cluster reaches it.
	Address netip.Addr
	Port    int32
	Emitter wideevent.Emitter
	// Registerer and MetricsNamespace take the package's metrics.
	Registerer       prometheus.Registerer
	MetricsNamespace string
	// Retry and Keep are retryPause and keepPause when zero.
	Retry time.Duration
	Keep  time.Duration
}

// Address writes this server's address as its Service's leader.
type Address struct {
	options   Options
	published prometheus.Gauge
	others    prometheus.Gauge
	failures  prometheus.Counter
	// superseded is the epoch up to which this server writes no more, nil while it may. It
	// outlives the slice.
	superseded atomic.Pointer[supersession]
	// known is what a look that failed had read, for the next try; Run's goroutine alone uses it.
	known known
}

// known are the Service and the slice as last read, nil where not; absent says that the read found no
// slice.
type known struct {
	served *service
	held   *endpointSlice
	absent bool
}

// supersession is the epoch a slice held that superseded this server, and why.
type supersession struct {
	epoch int64
	why   error
}

// New checks the options and registers the metrics, the address at not published.
func New(options *Options) (*Address, error) {
	if options == nil || options.API == nil || options.Namespace == "" || options.Service == "" ||
		!options.Address.IsValid() || options.Port <= 0 || options.Emitter == nil || options.Registerer == nil {
		return nil, errors.New("leaderaddress: the API, the Namespace, the Service, the Address, the Port, the Emitter and the Registerer are needed")
	}
	created := &Address{
		options: *options,
		published: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: options.MetricsNamespace, Subsystem: "leader_address", Name: "published",
			Help: "1 from the look that found the Service's slice naming this server until one finds it naming another.",
		}),
		others: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: options.MetricsNamespace, Subsystem: "leader_address", Name: "other_slices",
			Help: "Slices of the Service beside the leader's: their addresses get requests too.",
		}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: options.MetricsNamespace, Subsystem: "leader_address", Name: "failures_total",
			Help: "Looks at and writes of the Service's slices that failed.",
		}),
	}
	if created.options.Retry == 0 {
		created.options.Retry = retryPause
	}
	if created.options.Keep == 0 {
		created.options.Keep = keepPause
	}
	for _, collector := range []prometheus.Collector{created.published, created.others, created.failures} {
		if err := options.Registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("leaderaddress: register a metric: %w", err)
		}
	}
	return created, nil
}

// Run publishes this server as the leader of epoch and keeps it so until ctx ends, which the
// caller does when it leads no longer: a write that failed is tried again after a second, and a
// slice that went or was changed is written again. While the cluster's API is away it goes on
// trying and the server leads on. It ends with ErrSuperseded where a slice holds a higher epoch,
// which the caller takes as the loss of its leadership, and with nil when ctx ended. It calls
// superseded with that error before it says anything of it: the caller withdraws the leadership there,
// which no telling that blocks may hold up.
func (a *Address) Run(ctx context.Context, epoch int64, superseded func(why error)) error {
	defer a.published.Set(0)
	var said report
	for {
		wanted, written, err := a.publish(ctx, epoch)
		var others []string
		if err == nil {
			a.published.Set(1)
			others, err = a.otherSlices(ctx, wanted, epoch)
		}
		if errors.Is(err, ErrSuperseded) {
			superseded(err)
		}
		// A higher epoch is passed on even where ctx ended meanwhile: a pause must not swallow it.
		if ctx.Err() != nil && !errors.Is(err, ErrSuperseded) {
			return nil
		}
		wait := a.options.Keep
		if err != nil {
			a.failures.Inc()
			wait = a.options.Retry
			var limited *statusError
			if errors.As(err, &limited) { // a rate limit names its wait, within the pause between looks
				wait = max(wait, min(limited.retryAfter, a.options.Keep))
			}
		}
		said = a.say(said, epoch, written, others, err)
		if errors.Is(err, ErrSuperseded) {
			return err
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil
		}
	}
}

// report is what the last event said was wrong, "" for nothing, and when.
type report struct {
	wrong string
	at    time.Time
}

// say emits an event of a look at the slices that wrote, found something else wrong than the
// event before or nothing wrong after it, or the same wrong a minute on; it answers what stands
// said.
func (a *Address) say(said report, epoch int64, written bool, others []string, err error) report {
	wrong := strings.Join(others, ",")
	if err != nil {
		wrong = err.Error()
	}
	if !written && wrong == said.wrong && (wrong == "" || time.Since(said.at) < sayInterval) {
		return said
	}
	we := wideevent.Begin(a.options.Emitter, "leader_address.publish")
	defer we.Emit()
	we.String("leader_address.service", a.options.Service).Int64("leadership.epoch", epoch)
	if len(others) > 0 {
		we.Bool("degraded", true).String("leader_address.other_slices", strings.Join(others, ","))
	}
	if err != nil {
		we.Bool("degraded", true).Failure(err)
	} else {
		we.Success()
	}
	return report{wrong: wrong, at: time.Now()}
}

// otherSlices names the slices of the Service beside the leader's. They are not this server's to
// remove; it publishes all the same. The leader's own, listed, is judged as a read of it: another
// server may have written it since.
func (a *Address) otherSlices(ctx context.Context, wanted endpointSlice, epoch int64) ([]string, error) {
	var listed sliceList
	err := a.options.API.do(ctx, asked{
		method: http.MethodGet, path: slicesPath(a.options.Namespace), take: &listed,
		query: url.Values{"labelSelector": {serviceNameLabel + "=" + a.options.Service}},
	})
	if err != nil {
		return nil, fmt.Errorf("leaderaddress: list the Service's slices: %w", err)
	}
	var others []string
	own := false
	for _, slice := range listed.Items {
		if slice.Metadata.Name != wanted.Metadata.Name {
			others = append(others, slice.Metadata.Name)
			continue
		}
		own = true
		if _, err := a.judge(slice, wanted, epoch); err != nil {
			return nil, err
		}
	}
	if !own { // gone, or no longer the Service's
		a.published.Set(0)
	}
	slices.Sort(others)
	a.others.Set(float64(len(others)))
	return others, nil
}

// publish looks at the slice once and writes it where it does not name this server; it answers
// what the slice is to be, and whether it wrote. A look that the API did not answer keeps what it
// had read, so the next one goes on from there: the write is tried with it, and the API refuses one
// whose slice has changed since.
func (a *Address) publish(ctx context.Context, epoch int64) (wanted endpointSlice, written bool, err error) {
	if latched := a.superseded.Load(); latched != nil && epoch <= latched.epoch {
		a.published.Set(0)
		return wanted, false, latched.why
	}
	defer func() {
		var refused *statusError
		// an answer, success or refusal, ends what was kept
		if err == nil || errors.As(err, &refused) || errors.Is(err, errNotFound) || errors.Is(err, ErrSuperseded) {
			a.known = known{}
		}
	}()
	if a.known.served == nil {
		var served service
		if err := a.options.API.do(ctx, asked{method: http.MethodGet, path: servicePath(a.options.Namespace, a.options.Service), take: &served}); err != nil {
			return wanted, false, fmt.Errorf("leaderaddress: read the Service: %w", err)
		}
		a.known.served = &served
	}
	wanted, err = a.slice(*a.known.served, epoch)
	if err != nil {
		a.known = known{}
		return wanted, false, err
	}
	collection := slicesPath(a.options.Namespace)
	object := collection + "/" + url.PathEscape(wanted.Metadata.Name)
	if a.known.held == nil && !a.known.absent {
		if err = a.read(ctx, object); errors.Is(err, errNotFound) {
			a.known.absent, err = true, nil
		}
		if err != nil {
			return wanted, false, fmt.Errorf("leaderaddress: read the slice: %w", err)
		}
	}
	if a.known.absent { // an unanswered create is tried again as it is, a conflict has the slice read
		err = a.create(ctx, collection, wanted)
		return wanted, err == nil, err
	}
	held := *a.known.held
	current, err := a.judge(held, wanted, epoch)
	if err != nil {
		a.known = known{} // a slice nothing may be written over is read anew: an operator may delete it
		return wanted, false, err
	}
	if current {
		return wanted, false, nil
	}
	wanted.Metadata.ResourceVersion = held.Metadata.ResourceVersion
	// The server's own fields are written over what was read: what others added stays.
	wanted.Metadata.Labels = over(held.Metadata.Labels, wanted.Metadata.Labels)
	wanted.Metadata.Annotations = over(held.Metadata.Annotations, wanted.Metadata.Annotations)
	if err := a.options.API.do(ctx, asked{method: http.MethodPut, path: object, send: wanted}); err != nil {
		return wanted, false, fmt.Errorf("leaderaddress: replace the slice: %w", err)
	}
	return wanted, true, nil
}

// read keeps the slice at object as the one known.
func (a *Address) read(ctx context.Context, object string) error {
	var held endpointSlice
	if err := a.options.API.do(ctx, asked{method: http.MethodGet, path: object, take: &held}); err != nil {
		return err
	}
	a.known.held = &held
	return nil
}

// create writes the slice where there is none.
func (a *Address) create(ctx context.Context, collection string, wanted endpointSlice) error {
	a.published.Set(0)
	if err := a.options.API.do(ctx, asked{method: http.MethodPost, path: collection, send: wanted}); err != nil {
		return fmt.Errorf("leaderaddress: create the slice: %w", err)
	}
	return nil
}

// over is held with own's entries written over it.
func over(held, own map[string]string) map[string]string {
	written := maps.Clone(held)
	if written == nil {
		return own
	}
	maps.Copy(written, own)
	return written
}

// judge says what a slice the cluster holds makes of this server, of epoch: current where nothing
// is to be written, not current where the slice is to be replaced (a lower epoch, or this one with
// something changed that the Service gave it), ErrSuperseded, latched, for a higher epoch or for
// this one naming another address or port, and an error where the epoch cannot be read, which is
// no proof of a lower one. The published metric falls where requests no longer arrive here.
func (a *Address) judge(held, wanted endpointSlice, epoch int64) (current bool, err error) {
	if !routes(held, wanted) {
		a.published.Set(0)
	}
	holder, err := strconv.ParseInt(held.Metadata.Annotations[epochAnnotation], 10, 64)
	if err != nil {
		a.published.Set(0)
		return false, fmt.Errorf("leaderaddress: the slice %s is not replaced, its epoch cannot be read (delete it, the leader makes it anew): %w", held.Metadata.Name, err)
	}
	if holder < epoch {
		return false, nil
	}
	if holder == epoch && sameServer(held, wanted) {
		return holds(held, wanted), nil
	}
	err = fmt.Errorf("%w: it has epoch %d and names %v, this server has %d", ErrSuperseded, holder, addresses(held), epoch)
	a.superseded.Store(&supersession{epoch: holder, why: err})
	a.published.Set(0)
	return false, err
}

// sameServer says that held names the addresses and port numbers wanted does.
func sameServer(held, wanted endpointSlice) bool {
	return slices.Equal(addresses(held), addresses(wanted)) &&
		slices.EqualFunc(held.Ports, wanted.Ports, func(one, other endpointPort) bool { return one.Port == other.Port })
}

// routes says that the Service's requests arrive by held where wanted would send them.
func routes(held, wanted endpointSlice) bool {
	return held.Metadata.Labels[serviceNameLabel] == wanted.Metadata.Labels[serviceNameLabel] &&
		held.AddressType == wanted.AddressType && reflect.DeepEqual(held.Endpoints, wanted.Endpoints) && reflect.DeepEqual(held.Ports, wanted.Ports)
}

// holds says that held has everything wanted does. Labels and annotations that others add, as a
// cluster's admission may, take nothing from it.
func holds(held, wanted endpointSlice) bool {
	for key, value := range wanted.Metadata.Labels {
		if held.Metadata.Labels[key] != value {
			return false
		}
	}
	return routes(held, wanted) && reflect.DeepEqual(held.Metadata.OwnerReferences, wanted.Metadata.OwnerReferences)
}

// addresses are the addresses a slice names.
func addresses(slice endpointSlice) []string {
	var named []string
	for _, endpoint := range slice.Endpoints {
		named = append(named, endpoint.Addresses...)
	}
	return named
}

// slice is the slice that names this server: owned by the Service, so it goes with it, and its
// port named as the Service's, by which an ingress finds it.
func (a *Address) slice(served service, epoch int64) (endpointSlice, error) {
	name := served.Metadata.Name
	if len(served.Spec.Selector) > 0 || len(served.Spec.Ports) != 1 {
		return endpointSlice{}, fmt.Errorf("leaderaddress: the Service %s needs no selector and one port", name)
	}
	address, family := a.options.Address.Unmap(), "IPv4"
	if address.Is6() {
		family = "IPv6"
	}
	return endpointSlice{
		APIVersion: "discovery.k8s.io/v1", Kind: "EndpointSlice",
		Metadata: objectMeta{
			Name: name + sliceSuffix, Namespace: a.options.Namespace,
			Labels:          map[string]string{serviceNameLabel: name, managedByLabel: managedBy},
			Annotations:     map[string]string{epochAnnotation: strconv.FormatInt(epoch, 10)},
			OwnerReferences: []ownerReference{{APIVersion: "v1", Kind: "Service", Name: name, UID: served.Metadata.UID}},
		},
		AddressType: family,
		Endpoints:   []endpoint{{Addresses: []string{address.String()}, Conditions: conditions{Ready: true, Serving: true}}},
		Ports:       []endpointPort{{Name: served.Spec.Ports[0].Name, Port: a.options.Port, Protocol: "TCP"}},
	}, nil
}
