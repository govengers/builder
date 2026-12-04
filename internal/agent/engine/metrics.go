package engine

import (
	"fmt"
	"time"

	cerrdefs "github.com/containerd/errdefs"
	"github.com/prometheus/client_golang/prometheus"
)

// metrics are the runtime's calls by call and outcome, their durations, and the reopenings of the
// event stream (W8e).
type metrics struct {
	calls    *prometheus.CounterVec
	duration *prometheus.HistogramVec
	restarts prometheus.Counter
}

func newMetrics(registerer prometheus.Registerer, namespace string) (*metrics, error) {
	created := &metrics{
		calls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "agent", Name: "runtime_calls_total",
			Help: "Calls of the container runtime's Engine API by the agent, by call and outcome (ok or error; a missing image is an answer).",
		}, []string{"call", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "agent", Name: "runtime_call_duration_seconds",
			Help:    "Duration of the agent's Engine API calls, by call; an event stream's until it opened.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 20},
		}, []string{"call"}),
		restarts: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "agent", Name: "event_stream_restarts_total",
			Help: "Times the agent's Engine API event stream ended and was opened again (design B91: the digests are read again).",
		}),
	}
	for _, call := range []string{callPing, callImageInspect, callEvents} {
		created.duration.WithLabelValues(call)
		for _, outcome := range []string{outcomeOK, outcomeError} {
			created.calls.WithLabelValues(call, outcome)
		}
	}
	for _, collector := range []prometheus.Collector{created.calls, created.duration, created.restarts} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("engine: register metrics: %w", err)
		}
	}
	return created, nil
}

// The outcomes of a call.
const (
	outcomeOK    = "ok"
	outcomeError = "error"
)

// observe counts one call that began at began and ended with err.
func (m *metrics) observe(call string, began time.Time, err error) {
	outcome := outcomeOK
	if err != nil {
		outcome = outcomeError
	}
	m.calls.WithLabelValues(call, outcome).Inc()
	m.duration.WithLabelValues(call).Observe(time.Since(began).Seconds())
}

// errdefsNotFound says whether the runtime answered that the object does not exist.
func errdefsNotFound(err error) bool { return err != nil && cerrdefs.IsNotFound(err) }

// notFoundIsAnAnswer is err for the metrics: a missing object is an answer, not a failed call.
func notFoundIsAnAnswer(err error, missing bool) error {
	if missing {
		return nil
	}
	return err
}
