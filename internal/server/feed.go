package server

import (
	"errors"

	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
)

// NewChangeFeedErrors is the OnError of livewire's change feed (postgresadapter.ListenerOptions):
// a lost connection it retries and a notification it drops are each recorded on a wide event of
// their own (LOG-002, ERR-007) and counted in builder_change_feed_errors_total, which an alert
// watches: while the feed reconnects, live reads miss changes until its resync.
func NewChangeFeedErrors(emitter wideevent.Emitter, registerer prometheus.Registerer) (func(err error), error) {
	if emitter == nil || registerer == nil {
		return nil, errors.New("server: NewChangeFeedErrors needs an emitter and a registerer")
	}
	failures := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: Namespace, Subsystem: "change_feed", Name: "errors_total",
		Help: "Failures of livewire's change feed: lost connections it retries and notifications it dropped.",
	})
	if err := registerer.Register(failures); err != nil {
		return nil, err
	}
	return func(err error) {
		failures.Inc()
		we := wideevent.Begin(emitter, "livewire.change_feed")
		we.Bool("degraded", true).Failure(err)
		we.Emit()
	}, nil
}
