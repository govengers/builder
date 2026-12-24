package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
)

// FetchOutcome is how a step of a fetch ended (B116's builder_origin_fetches_total{outcome}).
type FetchOutcome string

// The outcomes, a closed set (MET-004).
const (
	OutcomePublished FetchOutcome = "published" // the step changed the mirror
	OutcomeUnchanged FetchOutcome = "unchanged" // the step found nothing to change
	OutcomeFailed    FetchOutcome = "failed"    // the origin, the relay, git or a check refused it
	OutcomeBounded   FetchOutcome = "bounded"   // a limit of B111
	OutcomeDiscarded FetchOutcome = "discarded" // the origin changed or the leader paused meanwhile
	OutcomeNoRoom    FetchOutcome = "no_room"   // the data volume could not hold it
)

var fetchOutcomes = []FetchOutcome{OutcomePublished, OutcomeUnchanged, OutcomeFailed, OutcomeBounded, OutcomeDiscarded, OutcomeNoRoom}

// StepOutcome is one step's end.
type StepOutcome struct {
	Outcome   FetchOutcome
	Err       error
	PackBytes int64
	Published *MirrorPublished
}

// Failed says whether the step failed: success is published or unchanged (B112).
func (o StepOutcome) Failed() bool {
	return o.Outcome != OutcomePublished && o.Outcome != OutcomeUnchanged
}

// stepFetched is a step that published.
type stepFetched struct {
	published *MirrorPublished
	packBytes int64
}

// stepOutcome classifies a step's end.
func stepOutcome(err error, fetched *stepFetched) StepOutcome {
	if err != nil {
		return StepOutcome{Outcome: outcomeOf(err), Err: err}
	}
	published := fetched.published
	outcome := OutcomeUnchanged
	if len(published.Deleted)+len(published.Rewritten)+len(published.Created)+len(published.Moved) > 0 || published.Imported {
		outcome = OutcomePublished
	}
	return StepOutcome{Outcome: outcome, PackBytes: fetched.packBytes, Published: published}
}

func outcomeOf(err error) FetchOutcome {
	switch {
	case errors.Is(err, model.ErrMirrorGenerationMoved), errors.Is(err, context.Canceled):
		return OutcomeDiscarded
	case errors.Is(err, model.ErrFetchBounded):
		return OutcomeBounded
	}
	return OutcomeFailed
}

// OriginFetch is one fetch's end: its steps, or the failure before them.
type OriginFetch struct {
	// PeriodEnded says whether the leading period the fetch began in is over, nil for never: what
	// such a fetch found says nothing about the period after it (B114).
	PeriodEnded func() bool
	// Generation is the project's origin generation the fetch read.
	Generation  int64
	ID          uuid.UUID
	Steps       map[MirrorStep]StepOutcome
	Before      error // a failure before the steps: the project, the mark, the relay
	NotMirrored bool  // the project has no mirrored origin (anymore)
	Duration    time.Duration
}

func (f OriginFetch) failedBefore(err error) OriginFetch {
	f.Before = err
	return f
}

// failedSteps answers, per step the fetch decided, whether it failed: a failure before the steps
// fails both; a discarded step, and a fetch discarded before its steps, decide nothing.
func (f OriginFetch) failedSteps() map[MirrorStep]bool {
	if f.Before != nil {
		if outcomeOf(f.Before) == OutcomeDiscarded {
			return nil
		}
		return bothFailed()
	}
	decided := map[MirrorStep]bool{}
	for step, outcome := range f.Steps {
		if outcome.Outcome != OutcomeDiscarded {
			decided[step] = outcome.Failed()
		}
	}
	return decided
}

func bothFailed() map[MirrorStep]bool {
	return map[MirrorStep]bool{MirrorStepProtected: true, MirrorStepOther: true}
}

// Failed says whether a step failed or the fetch failed before its steps.
func (f OriginFetch) Failed() bool {
	if f.Before != nil {
		return true
	}
	for _, step := range f.Steps {
		if step.Failed() {
			return true
		}
	}
	return false
}

// Discarded says whether the fetch ended only because the origin changed or the leader paused:
// the next leading period or the change's own request fetches again, no retry is due.
func (f OriginFetch) Discarded() bool {
	if f.Before != nil {
		return outcomeOf(f.Before) == OutcomeDiscarded
	}
	for _, step := range f.Steps {
		if step.Failed() && step.Outcome != OutcomeDiscarded {
			return false
		}
	}
	return len(f.Steps) > 0
}

// Succeeded says whether every step of the fetch succeeded (B113's "not on the origin's
// branches"); Protected whether its protected step did (B114's lift of a withdrawal).
func (f OriginFetch) Succeeded() bool {
	return f.Before == nil && !f.NotMirrored && len(f.Steps) == 2 && !f.Failed()
}

// OriginMetrics are B116's metrics of the fetches.
type OriginMetrics struct {
	fetches   *prometheus.CounterVec
	duration  prometheus.Histogram
	bytes     prometheus.Histogram
	staleness *staleness
}

// NewOriginMetrics registers the metrics of the origin's fetches.
func NewOriginMetrics(registerer prometheus.Registerer, namespace string) (*OriginMetrics, error) {
	created := &OriginMetrics{
		fetches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "origin", Name: "fetches_total",
			Help: "Steps of the origins' fetches, by outcome and step (protected, other).",
		}, []string{"outcome", "step"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "origin", Name: "fetch_duration_seconds",
			Help:    "How long a fetch of an origin took, both steps.",
			Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 300, 1200, 2400},
		}),
		bytes: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "origin", Name: "fetch_bytes",
			Help:    "The size of a step's pack.",
			Buckets: prometheus.ExponentialBuckets(1024, 8, 9),
		}),
		staleness: &staleness{
			description: prometheus.NewDesc(prometheus.BuildFQName(namespace, "origin", "stale_seconds"),
				"Seconds since a project's mirror is stale, by step; absent when it is not.", []string{"project", "step"}, nil),
			since: map[uuid.UUID]map[MirrorStep]time.Time{}, now: time.Now,
		},
	}
	for _, outcome := range fetchOutcomes {
		for _, step := range mirrorSteps {
			created.fetches.WithLabelValues(string(outcome), string(step))
		}
	}
	for _, collector := range []prometheus.Collector{created.fetches, created.duration, created.bytes, created.staleness} {
		if err := registerer.Register(collector); err != nil {
			return nil, fmt.Errorf("origin: register metrics: %w", err)
		}
	}
	return created, nil
}

func (m *OriginMetrics) fetched(outcome FetchOutcome, step MirrorStep, duration time.Duration, packBytes int64) {
	m.fetches.WithLabelValues(string(outcome), string(step)).Inc()
	if step == MirrorStepProtected && duration > 0 {
		m.duration.Observe(duration.Seconds())
	}
	if packBytes > 0 {
		m.bytes.Observe(float64(packBytes))
	}
}

// stale records since when the project's steps are stale; a step that is not has no series.
func (m *OriginMetrics) stale(project uuid.UUID, staleSince map[MirrorStep]time.Time) {
	m.staleness.mutex.Lock()
	defer m.staleness.mutex.Unlock()
	if len(staleSince) == 0 {
		delete(m.staleness.since, project)
		return
	}
	m.staleness.since[project] = maps.Clone(staleSince)
}

// forget deletes the project's series: it has no mirrored origin (anymore).
func (m *OriginMetrics) forget(project uuid.UUID) {
	m.stale(project, nil)
}

// staleness is builder_origin_stale_seconds{project,step}, computed at each scrape, so it grows
// while the step stays stale and no fetch ends.
type staleness struct {
	description *prometheus.Desc
	now         func() time.Time
	mutex       sync.Mutex
	since       map[uuid.UUID]map[MirrorStep]time.Time
}

func (s *staleness) Describe(descriptions chan<- *prometheus.Desc) {
	descriptions <- s.description
}

func (s *staleness) Collect(metrics chan<- prometheus.Metric) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	now := s.now()
	for project, steps := range s.since {
		for step, since := range steps {
			metrics <- prometheus.MustNewConstMetric(s.description, prometheus.GaugeValue, now.Sub(since).Seconds(), project.String(), string(step))
		}
	}
}
