package execute

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

// The kinds of evidence B88 establishes a run's end by, as builder_agent_evidence_total counts
// them: the fast path (one process left and an echo) or the slow one (killed, the die awaited,
// inspected), and what fell short (B88's errored kinds).
const (
	evidenceFast          = "fast"
	evidenceSlow          = "slow"
	evidenceEventsLost    = "events_lost"
	evidenceMemoryGone    = "memory_gone"
	evidenceMemoryMissing = "memory_missing"
	evidenceNoReport      = "no_report"
	evidenceNoStart       = "no_start"
	evidenceDiskFull      = "disk_full"
	evidenceStopped       = "stopped"
)

// metrics are the executor's: the runs it executes and the evidence their ends were established by.
type metrics struct {
	executing   prometheus.Gauge
	unremovable prometheus.Gauge
	evidence    *prometheus.CounterVec
}

// RegisterMetrics registers the executor's metrics without an executor, for what reads their names.
func RegisterMetrics(registerer prometheus.Registerer, namespace string) error {
	_, err := newMetrics(registerer, namespace)
	return err
}

// newMetrics registers the executor's metrics with registerer, every evidence kind at 0; nil
// registers nothing.
func newMetrics(registerer prometheus.Registerer, namespace string) (*metrics, error) {
	created := &metrics{
		executing: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "agent", Name: "runs_executing",
			Help: "Runs the agent executes now, from the claim of their sandbox to their verdict (design B88).",
		}),
		unremovable: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace, Subsystem: "agent", Name: "unremovable_directories",
			Help: "Sandbox directories that could not be removed and are still there (design B86).",
		}),
		evidence: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "agent", Name: "evidence_total",
			Help: "Runs by the evidence of their end (design B88): fast or slow path, and what fell short.",
		}, []string{"kind"}),
	}
	for _, kind := range []string{
		evidenceFast, evidenceSlow, evidenceEventsLost, evidenceMemoryGone, evidenceMemoryMissing, evidenceNoReport, evidenceNoStart, evidenceStopped, evidenceDiskFull,
	} {
		created.evidence.WithLabelValues(kind)
	}
	if registerer == nil {
		return created, nil
	}
	for _, collector := range []prometheus.Collector{created.executing, created.unremovable, created.evidence} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("execute: %w", err)
		}
	}
	return created, nil
}

// observe counts the kinds of evidence a run's end was established by.
func (m *metrics) observe(evidence Evidence) {
	count := func(kind string) { m.evidence.WithLabelValues(kind).Inc() }
	switch {
	case evidence.Stopped:
		count(evidenceStopped)
	case evidence.NoStart:
		count(evidenceNoStart)
	case evidence.NoReport:
		count(evidenceNoReport)
	}
	if evidence.OutOfRoom != "" {
		count(evidenceDiskFull)
	}
	if evidence.EventsLost {
		count(evidenceEventsLost)
	}
	if evidence.Exited == nil {
		return
	}
	if evidence.SlowPath {
		count(evidenceSlow)
	} else {
		count(evidenceFast)
	}
	switch {
	case evidence.Memory.Gone:
		count(evidenceMemoryGone)
	case !evidence.Memory.Read:
		count(evidenceMemoryMissing)
	}
}
