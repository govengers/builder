package replica

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"
)

// Gauges are how a server's copies stand, each read at a scrape.
type Gauges struct {
	// Complete says whether a standby's copies are complete; Lag how many seconds ago they last
	// were.
	Complete func() bool
	Lag      func() float64
	// Short says whether a standby is under its disk floor.
	Short func() bool
}

// RegisterMetrics registers how this server's copies stand (B166).
func RegisterMetrics(registerer prometheus.Registerer, namespace string, gauges *Gauges) error {
	truth := func(name, help string, value func() bool) prometheus.GaugeFunc {
		return prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: namespace, Subsystem: "replica", Name: name, Help: help}, func() float64 {
			if value() {
				return 1
			}
			return 0
		})
	}
	behind := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace, Subsystem: "replica", Name: "lag_seconds",
		Help: "Seconds since this standby's copies were last complete; +Inf when they never were, 0 on the leader.",
	}, gauges.Lag)
	return errors.Join(
		registerer.Register(truth("complete", "Whether this standby's copies of the leader's repositories and files are complete (1); 0 on the leader.", gauges.Complete)),
		registerer.Register(behind),
		registerer.Register(truth("short_of_room", "Whether this standby is under its disk floor and copies no file (1).", gauges.Short)),
	)
}
