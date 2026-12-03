package leadership

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// metrics tell an operator whether the server leads, how often it lost its database and how many
// sessions its drains ended (MET-004: the labels are the closed sets states and the causes).
type metrics struct {
	state   *prometheus.GaugeVec
	pauses  *prometheus.CounterVec
	drained prometheus.Counter
}

func newMetrics(registerer prometheus.Registerer, namespace string, leader *Leader) (metrics, error) {
	created := metrics{
		state: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "state",
			Help: "1 for the server's state in its installation's leadership (standby, leading, paused), 0 for the others.",
		}, []string{"state"}),
		pauses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "pauses_total",
			Help: "Pauses after a lost database, by what noticed it: the lock session or a statement.",
		}, []string{"cause"}),
		drained: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "drained_sessions_total",
			Help: "Sessions of the installation the drains ended: a former process's, or this one's from before a pause.",
		}),
	}
	epoch := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "leadership", Name: "epoch",
		Help: "The epoch this server acquired; 0 before it led.",
	}, func() float64 { return float64(leader.Epoch()) })
	for _, cause := range []string{causeLockSession, causeStatement} {
		created.pauses.WithLabelValues(cause)
	}
	created.setState(StateStandby)
	for _, collector := range []prometheus.Collector{created.state, created.pauses, created.drained, epoch} {
		if err := registerer.Register(collector); err != nil {
			return metrics{}, fmt.Errorf("leadership: register metrics: %w", err)
		}
	}
	return created, nil
}

// setState sets the gauge of state to 1 and the others to 0.
func (m metrics) setState(current State) {
	for _, state := range states {
		value := 0.0
		if state == current {
			value = 1
		}
		m.state.WithLabelValues(string(state)).Set(value)
	}
}
