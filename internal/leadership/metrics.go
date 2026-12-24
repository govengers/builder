package leadership

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics tell an operator whether the server leads, how often it lost its database and how many
// sessions its drains ended (MET-004: the labels are the closed sets of the states and the
// causes). They are registered before the server waits for the data directory's lock, so a
// standby reports itself.
type Metrics struct {
	state   *prometheus.GaugeVec
	pauses  *prometheus.CounterVec
	drained prometheus.Counter
	epoch   prometheus.Gauge
	// warm is this server's own, warmStandbys what the leader sees of the others (B164).
	warm         prometheus.Gauge
	warmStandbys prometheus.Gauge
	standbys     prometheus.Gauge
}

// NewMetrics registers the leadership's metrics, the state at standby.
func NewMetrics(registerer prometheus.Registerer, namespace string) (*Metrics, error) {
	created := &Metrics{
		state: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "state",
			Help: "1 for the server's state in its installation's leadership (standby, leading, paused), 0 for the others.",
		}, []string{"state"}),
		pauses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "pauses_total",
			Help: "Pauses after a lost database, by what noticed it: the lock session, a statement, a write of unknown outcome, a failed establishment.",
		}, []string{"cause"}),
		drained: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "drained_sessions_total",
			Help: "Sessions of the installation the drains ended: a former process's, or this one's from before a pause.",
		}),
		epoch: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "epoch",
			Help: "The epoch this server acquired; 0 before it led.",
		}),
		warm: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "warm",
			Help: "1 while this server is a standby that could take over now.",
		}),
		standbys: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "standbys_enabled",
			Help: "1 on a server with STANDBYS.",
		}),
		warmStandbys: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "leadership", Name: "warm_standbys",
			Help: "The standbys the leader sees that could take over now; 0 on every other server.",
		}),
	}
	for _, cause := range causes {
		created.pauses.WithLabelValues(cause)
	}
	created.setState(StateStandby)
	for _, collector := range []prometheus.Collector{created.state, created.pauses, created.drained, created.epoch, created.warm, created.warmStandbys, created.standbys} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("leadership: register metrics: %w", err)
		}
	}
	return created, nil
}

// setState sets the gauge of state to 1 and the others to 0.
func (m *Metrics) setState(current State) {
	for _, state := range states {
		value := 0.0
		if state == current {
			value = 1
		}
		m.state.WithLabelValues(string(state)).Set(value)
	}
}
