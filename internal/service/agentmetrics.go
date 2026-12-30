package service

import (
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// dispatchMetrics are the dispatch's own (W8d): its assignments by outcome, the runs the leader
// gave up by reason, and the launch of an agent's run by its sandbox (B99). Every label is a
// closed set (MET-004).
type dispatchMetrics struct {
	assignments *prometheus.CounterVec
	lost        *prometheus.CounterVec
	launch      *prometheus.HistogramVec
	uncopied    prometheus.Counter
}

// The outcomes of an assignment's write, the label set of builder_assignments_total.
var assignOutcomes = []string{assignSent, assignWelcome, assignEnded, assignFailed, assignMoved, assignBlocked}

// assignMoved is an assignment the record refused: the run moved meanwhile.
const assignMoved = "moved"

// The reasons of a run the leader gave up, the label set of builder_runs_lost_total.
var lostReasons = map[string]string{
	model.SummaryLostAgent: "lost_agent", model.SummaryAgentRestarted: "agent_restarted",
	model.SummaryAgentRevoked: "agent_revoked", model.SummaryAgentDidNotReport: "did_not_report",
	model.SummaryRunEnded: "run_ended", summaryRunCancelled: "run_cancelled", model.SummaryImageMovedSinceBuild: "image_moved",
	model.SummaryImagesMoved:          "images_moved",
	model.SummaryForeignProjectPrefix: "foreign_project",
}

// lostReason is the label of a summary a run was given up with.
func lostReason(summary string) string {
	if strings.HasPrefix(summary, model.SummaryForeignProjectPrefix) {
		summary = model.SummaryForeignProjectPrefix // it names the project
	}
	return lostReasons[summary]
}

// The sandboxes of a launch, the label set of builder_runs_launch_seconds.
var launchSandboxes = []string{"ready", "cold"}

// newDispatchMetrics registers the dispatch's metrics.
func newDispatchMetrics(registerer prometheus.Registerer, namespace string) (dispatchMetrics, error) {
	metrics := dispatchMetrics{
		assignments: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Name: "assignments_total",
			Help: "Assignments of runs to agents (design B83) by outcome: sent, in_welcome (its connection went first), ended_meanwhile, moved, blocked, failed.",
		}, []string{"outcome"}),
		lost: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: "runs", Name: "lost_total",
			Help: "Agents' runs the leader ended errored without their verdict (design B85, B86), by reason.",
		}, []string{"reason"}),
		uncopied: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Name: "settled_uncopied_total",
			Help: "Agents told to forget a log after 5 s without a standby that had it (design B166): a standby is behind.",
		}),
		launch: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: namespace, Subsystem: "runs", Name: "launch_seconds",
			Help:    "From an agent's run's push received, or its queue for a run with ref, to the runner's start of its command (design B99), by sandbox: ready or cold.",
			Buckets: []float64{0.05, 0.1, 0.2, 0.3, 0.5, 1, 2, 5, 10, 30, 60, 120},
		}, []string{"sandbox"}),
	}
	for _, outcome := range assignOutcomes {
		metrics.assignments.WithLabelValues(outcome)
	}
	for _, reason := range lostReasons {
		metrics.lost.WithLabelValues(reason)
	}
	for _, sandbox := range launchSandboxes {
		metrics.launch.WithLabelValues(sandbox)
	}
	for _, collector := range []prometheus.Collector{metrics.assignments, metrics.lost, metrics.launch, metrics.uncopied} {
		if err := registerer.Register(collector); err != nil {
			return dispatchMetrics{}, err
		}
	}
	return metrics, nil
}

// runTrack is what the dispatch learns of an agent's run beside the record: where its launch is
// measured from, its agent's receipt of the assign and its sandbox (B99), kept until the run ends.
type runTrack struct {
	launchFrom *time.Time
	delivered  *time.Time
	sandbox    string
	launched   bool
	// project is the run's, whose objects and files its agent may fetch (B134, B144).
	project uuid.UUID
}

// track keeps what the run says of its launch; the caller holds the mutex.
func (d *AgentDispatch) track(run model.Run) {
	if _, tracked := d.tracks[run.ID]; tracked {
		return
	}
	from := run.Stages.PushReceived
	if from == nil {
		from = run.QueuedAt
	}
	d.tracks[run.ID] = &runTrack{launchFrom: from, delivered: run.Stages.Delivered, project: run.ProjectID}
}

// event takes the agent's accepted and started of its assignment (B83, B87): the receipt of the
// assign and its sandbox, and the launch's end.
func (d *AgentDispatch) event(key uuid.UUID, event protocol.AssignmentEvent) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	owner, owned := d.running[event.Assignment]
	current := d.tracks[event.Assignment]
	if !owned || owner.agent != key || owner.fence != event.Fence || current == nil {
		return
	}
	switch event.Type {
	case protocol.TypeAccepted:
		if current.delivered == nil {
			current.delivered = new(event.At)
		}
		current.sandbox = event.Sandbox
	case protocol.TypeStarted:
		if !current.launched && current.launchFrom != nil && (current.sandbox == "ready" || current.sandbox == "cold") {
			current.launched = true
			d.metrics.launch.WithLabelValues(current.sandbox).Observe(max(event.At.Sub(*current.launchFrom), 0).Seconds())
		}
	}
}

// sandboxKind is the sandbox the agent ran the assignment in, `ready` or `cold`, as its accepted
// said; empty when the dispatch did not see one of the two.
func (d *AgentDispatch) sandboxKind(assignment uuid.UUID) string {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if current := d.tracks[assignment]; current != nil && (current.sandbox == "ready" || current.sandbox == "cold") {
		return current.sandbox
	}
	return ""
}

// delivered is the agent's receipt of the run's assign, if the dispatch saw it.
func (d *AgentDispatch) delivered(run uuid.UUID) *time.Time {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if current := d.tracks[run]; current != nil {
		return current.delivered
	}
	return nil
}
