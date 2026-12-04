package origin

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics count what the relay refused, by reason (B116).
type Metrics struct {
	refusals *prometheus.CounterVec
}

// NewMetrics registers the relay's metrics.
func NewMetrics(registerer prometheus.Registerer, namespace string) (*Metrics, error) {
	created := &Metrics{
		refusals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "origin", Name: "relay_refused_total",
			Help: "Requests of git the origin relay refused and answers it ended, by reason.",
		}, []string{"reason"}),
	}
	for _, reason := range Reasons {
		created.refusals.WithLabelValues(string(reason))
	}
	if err := registerer.Register(created.refusals); err != nil {
		return nil, fmt.Errorf("origin: register metrics: %w", err)
	}
	return created, nil
}

func (m *Metrics) refused(reason Reason) {
	if m == nil {
		return
	}
	m.refusals.WithLabelValues(string(reason)).Inc()
}
