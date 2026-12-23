package service

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
)

// absentReadTimeout bounds the read of the absent agents at a scrape.
const absentReadTimeout = 5 * time.Second

// AgentAbsence are builder_agents_absent and builder_agents_absent_seconds, read at each scrape:
// an agent is expected by the record's knowledge of it, which outlives the hub. Without a hub and
// while the server does not lead there is no connection to miss: both are 0, and the absences go
// on counting, an agent's until it is seen again. A read that fails gives no sample, never a false
// 0.
type AgentAbsence struct {
	count   *prometheus.Desc
	longest *prometheus.Desc
	hub     atomic.Pointer[AgentHub]
}

// NewAgentAbsence registers the two series; a standby has them before it has a hub.
func NewAgentAbsence(registerer prometheus.Registerer, namespace string) (*AgentAbsence, error) {
	absence := &AgentAbsence{
		count: prometheus.NewDesc(prometheus.BuildFQName(namespace, "", "agents_absent"),
			"Agents that are expected, their key not revoked and they not forgotten, but have no current connection to the leader.", nil, nil),
		longest: prometheus.NewDesc(prometheus.BuildFQName(namespace, "", "agents_absent_seconds"),
			"For how long the expected agent that is absent the longest has been so without a break, as this leader saw it.", nil, nil),
	}
	if err := registerer.Register(absence); err != nil {
		return nil, fmt.Errorf("register the absent agents' metrics: %w", err)
	}
	return absence, nil
}

// Describe implements prometheus.Collector.
func (a *AgentAbsence) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- a.count
	descriptions <- a.longest
}

// Collect implements prometheus.Collector.
func (a *AgentAbsence) Collect(metrics chan<- prometheus.Metric) {
	var (
		count   int
		longest time.Duration
	)
	if hub := a.hub.Load(); hub != nil {
		ctx, cancel := context.WithTimeout(context.Background(), absentReadTimeout)
		defer cancel()
		var err error
		if count, longest, err = hub.absence(ctx); err != nil {
			return
		}
	}
	metrics <- prometheus.MustNewConstMetric(a.count, prometheus.GaugeValue, float64(count))
	metrics <- prometheus.MustNewConstMetric(a.longest, prometheus.GaugeValue, longest.Seconds())
}

// absence counts the expected agents without a connection and answers the longest of their
// absences: since the connection ended, or since this leader first missed the agent.
func (h *AgentHub) absence(ctx context.Context) (int, time.Duration, error) {
	if h.Admit() != nil {
		return 0, 0, nil // the timers stay: a pause of the leadership ends no agent's absence
	}
	h.mutex.Lock()
	connected := slices.AppendSeq(make([]uuid.UUID, 0, len(h.current)), maps.Keys(h.current))
	h.mutex.Unlock()
	read := time.Now()
	absent, err := h.records.Absent(ctx, connected)
	if err != nil {
		return 0, 0, err
	}
	h.mutex.Lock()
	defer h.mutex.Unlock()
	now := time.Now()
	count, longest := 0, time.Duration(0)
	missed := make(map[uuid.UUID]bool, len(absent))
	for _, key := range absent {
		missed[key] = true
		if _, back := h.current[key]; back {
			continue
		}
		since, known := h.absentSince[key]
		if !known {
			since, h.absentSince[key] = now, now
		}
		count++
		longest = max(longest, now.Sub(since))
	}
	// An agent no longer expected goes; one whose connection ended during the read stays.
	maps.DeleteFunc(h.absentSince, func(key uuid.UUID, since time.Time) bool { return !missed[key] && since.Before(read) })
	return count, longest, nil
}
