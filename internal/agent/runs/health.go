package runs

import (
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// A host that cannot prepare sandboxes is free first and takes the queue with it. After two such
// failures in a row, of different runs, the agent holds its slots back for a while and then offers
// one: a sandbox that is prepared opens all again, one that fails doubles the wait.
const (
	withholdFirst = 30 * time.Second
	// withholdCap bounds the wait at ten times its first length, 5 minutes.
	withholdCap = 10
)

// health is what the agent knows of its sandboxes' preparation; the machine's lock guards it. It
// lives in memory alone: an agent started again tries anew.
type health struct {
	// last is the failure a next one is counted with, nil after a prepared sandbox.
	last *failure
	// reason says why the slots are held back, empty while they are not; offering is the one slot
	// offered then, and probe the assignment that took it.
	reason   string
	offering bool
	probe    Pair
	wait     time.Duration
	timer    *time.Timer
}

// failure is one sandbox that could not be prepared, and whose it was.
type failure struct {
	unprepared model.Unprepared
	run        string
	tree       string
	image      string
}

// confirms says whether next, after first, speaks against the host rather than a project: another
// run, and where a fetch, a checkout or a container failed both times without running out of time,
// another tree (fetch, checkout) or another image (container) too.
func confirms(first, next failure) bool {
	if first.run == next.run {
		return false
	}
	if first.unprepared.Timeout || next.unprepared.Timeout || first.unprepared.Stage != next.unprepared.Stage {
		return true
	}
	if next.unprepared.Stage == model.PreparationFetch || next.unprepared.Stage == model.PreparationCheckout {
		return first.tree != next.tree
	}
	return next.unprepared.Stage != model.PreparationContainer || first.image != next.image
}

// take notes the assignment that came for the one slot offered.
func (h *health) take(pair Pair) {
	if h.offering {
		h.offering, h.probe = false, pair
	}
}

// dropProbe offers the slot again when the assignment that took it ends before it executes: no
// execution would say anything of the host. The machine's lock is held.
func (h *health) dropProbe(pair Pair) {
	if h.reason != "" && h.probe == pair {
		h.probe, h.offering = Pair{}, true
	}
}

// free is what of the free slots is offered.
func (h *health) free(free int) int {
	switch {
	case h.reason == "":
		return free
	case h.offering:
		return min(1, free)
	}
	return 0
}

// judgeHealth takes what a pair's execution says of its sandbox's preparation; the lock is held.
// A sandbox whose start was told counted then, not at its end: the end of a long job says nothing
// of the host as it is now.
func (m *Machine) judgeHealth(kept *pair, execution Execution) {
	assign := kept.assign
	pair := Pair{Assignment: assign.Assignment, Fence: assign.Fence}
	probed := m.health.reason != "" && m.health.probe == pair
	if probed {
		m.health.probe = Pair{}
	}
	switch {
	case execution.Prepared && !kept.started:
		m.prepared()
	case execution.Unprepared != nil && execution.Unprepared.HostsFault():
		m.unprepared(assign, *execution.Unprepared, probed)
	case probed:
		m.offerAfter(m.health.wait) // the probe said nothing of the host
	}
}

// prepared opens every slot again; the lock is held.
func (m *Machine) prepared() {
	m.health.last = nil
	if m.health.reason == "" {
		return
	}
	m.health.stop()
	m.health = health{}
	m.sayHealth()
	m.enqueueCapacity()
}

// unprepared counts a failure that can be the host's; the lock is held. While the slots are held
// back only the probe's counts: what was assigned before may still fail.
func (m *Machine) unprepared(assign protocol.Assign, unprepared model.Unprepared, probed bool) {
	next := failure{unprepared: unprepared, run: assign.Run.String(), tree: assign.Tree, image: assign.Image}
	switch {
	case m.health.reason != "":
		if !probed {
			return
		}
		m.health.wait = min(2*m.health.wait, withholdCap*m.withholdFirst())
	case m.health.last == nil || !confirms(*m.health.last, next):
		m.health.last = &next
		return
	default:
		m.health.wait = m.withholdFirst()
	}
	m.health.last, m.health.reason, m.health.offering = &next, unprepared.String(), false
	m.sayHealth()
	m.offerAfter(m.health.wait)
	m.enqueueCapacity()
}

// offerAfter offers one slot once wait has passed; the lock is held.
func (m *Machine) offerAfter(wait time.Duration) {
	m.health.stop()
	var timer *time.Timer
	timer = time.AfterFunc(wait, func() {
		m.mutex.Lock()
		defer m.mutex.Unlock()
		if m.health.timer != timer {
			return // stopped, or armed anew
		}
		m.health.timer, m.health.offering = nil, true
		m.enqueueCapacity()
	})
	m.health.timer = timer
}

func (h *health) stop() {
	if h.timer != nil {
		h.timer.Stop()
		h.timer = nil
	}
}

func (m *Machine) withholdFirst() time.Duration {
	if m.options.Withhold > 0 {
		return m.options.Withhold
	}
	return withholdFirst
}

// sayHealth says that the slots are held back, or open again; the lock is held.
func (m *Machine) sayHealth() {
	we := wideevent.Begin(m.options.Emitter, "agent.health")
	defer we.Emit()
	we.Bool("agent.health.withheld", m.health.reason != "").String("agent.health.reason", m.health.reason).
		Int64("agent.health.wait_ms", m.health.wait.Milliseconds()).Success()
}
