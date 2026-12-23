package containers

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are a runtime's calls by call and outcome, their durations, and the reopenings of its
// event stream (W8e): the same series whatever runtime the agent runs.
type Metrics struct {
	Calls    *prometheus.CounterVec
	Duration *prometheus.HistogramVec
	Restarts prometheus.Counter
}

// The outcomes of a call.
const (
	OutcomeOK    = "ok"
	OutcomeError = "error"
)

// NewMetrics registers a runtime's metrics, with a series for each of calls from the start.
func NewMetrics(registerer prometheus.Registerer, namespace string, calls []string) (*Metrics, error) {
	created := &Metrics{
		Calls: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "agent", Name: "runtime_calls_total",
			Help: "Calls of the container runtime's API by the agent, by call and outcome (ok or error; a missing image is an answer).",
		}, []string{"call", "outcome"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "agent", Name: "runtime_call_duration_seconds",
			Help:    "Duration of the agent's runtime calls, by call; an event stream's until it opened.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 20},
		}, []string{"call"}),
		Restarts: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "agent", Name: "event_stream_restarts_total",
			Help: "Times the agent's runtime event stream ended after it had opened; each is opened again and the agent lists its containers again (design B88).",
		}),
	}
	for _, call := range calls {
		created.Duration.WithLabelValues(call)
		for _, outcome := range []string{OutcomeOK, OutcomeError} {
			created.Calls.WithLabelValues(call, outcome)
		}
	}
	for _, collector := range []prometheus.Collector{created.Calls, created.Duration, created.Restarts} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("register the runtime's metrics: %w", err)
		}
	}
	return created, nil
}

// Observe counts one call that began at began and ended with err.
func (m *Metrics) Observe(call string, began time.Time, err error) {
	outcome := OutcomeOK
	if err != nil {
		outcome = OutcomeError
	}
	m.Calls.WithLabelValues(call, outcome).Inc()
	m.Duration.WithLabelValues(call).Observe(time.Since(began).Seconds())
}
