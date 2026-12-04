package git

import (
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
)

// HoldMetrics measure the holds of the repositories' objects by kind (B117): how long a hold
// waited for the gate and the lock, and the holds a collection's window kept out (a push's 503
// among them).
type HoldMetrics struct {
	waits    *prometheus.HistogramVec
	failures *prometheus.CounterVec
}

// NewHoldMetrics registers the holds' metrics.
func NewHoldMetrics(registerer prometheus.Registerer, namespace string) (*HoldMetrics, error) {
	created := &HoldMetrics{
		waits: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "git", Name: "hold_wait_seconds",
			Help:    "How long a hold of a repository's objects waited for an object collection's window, by kind (design B117).",
			Buckets: []float64{0.001, 0.01, 0.1, 1, 5, 20, 60, 300, 1800},
		}, []string{"kind"}),
		failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "git", Name: "hold_failures_total",
			Help: "Holds of a repository's objects an object collection's window kept out, by kind; a push's 503 is one (design B117).",
		}, []string{"kind"}),
	}
	for _, kind := range model.HoldKinds() {
		created.waits.WithLabelValues(string(kind))
		created.failures.WithLabelValues(string(kind))
	}
	for _, collector := range []prometheus.Collector{created.waits, created.failures} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("git: register metrics: %w", err)
		}
	}
	return created, nil
}

// observe measures one hold: its wait, and a window that kept it out. A hold whose operation
// ended while it waited measures its wait only.
func (m *HoldMetrics) observe(kind model.HoldKind, waited time.Duration, err error) {
	if m == nil {
		return
	}
	m.waits.WithLabelValues(string(kind)).Observe(waited.Seconds())
	if errors.Is(err, model.ErrObjectsCollected) {
		m.failures.WithLabelValues(string(kind)).Inc()
	}
}
