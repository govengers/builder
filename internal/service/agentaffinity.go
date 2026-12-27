package service

import (
	"container/list"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// affinitySlack is how many busy slots above the emptiest candidate the agent that last executed
// a run's workspace may have and still be preferred (B155).
const affinitySlack = 2

// affinityKeys is how many keys the memory holds: of more, the one noted longest ago is
// forgotten, which costs its next run one cold start.
const affinityKeys = 4096

// affinityMemory is the agent that last executed each affinity key, for the keys noted last; a
// nil one, of an affinity switched off, holds none. Its owner's mutex guards it.
type affinityMemory struct {
	maximum int
	byKey   map[affinityKey]*list.Element // of affinityNote
	recent  *list.List                    // the note made last in front
}

type affinityNote struct {
	key   affinityKey
	agent uuid.UUID
}

func newAffinityMemory(maximum int) *affinityMemory {
	return &affinityMemory{maximum: maximum, byKey: map[affinityKey]*list.Element{}, recent: list.New()}
}

func (m *affinityMemory) note(key affinityKey, agent uuid.UUID) {
	if m == nil {
		return
	}
	if element, known := m.byKey[key]; known {
		element.Value = affinityNote{key: key, agent: agent}
		m.recent.MoveToFront(element)
		return
	}
	m.byKey[key] = m.recent.PushFront(affinityNote{key: key, agent: agent})
	if m.recent.Len() > m.maximum {
		oldest, _ := m.recent.Remove(m.recent.Back()).(affinityNote)
		delete(m.byKey, oldest.key)
	}
}

// last answers the agent that last executed the key, uuid.Nil where none is remembered.
func (m *affinityMemory) last(key affinityKey) uuid.UUID {
	if m == nil {
		return uuid.Nil
	}
	element, known := m.byKey[key]
	if !known {
		return uuid.Nil
	}
	noted, _ := element.Value.(affinityNote)
	return noted.agent
}

// affinityKey names what a run leaves warm on the agent that executes it (B155): the caches of a
// project's recipe, for a part those of that part and shard (B135, B137). A kind of run that leaves caches of its own adds its field here and in
// affinityOf.
type affinityKey struct {
	project uuid.UUID
	recipe  string
	part    string
	shard   model.Shard
}

func affinityOf(run model.Run) affinityKey {
	return affinityKey{project: run.ProjectID, recipe: run.Recipe.Name, part: run.Part, shard: run.Shard}
}

// How an assignment went by the affinity, a field of its event.
const (
	affinityNone  = "none"  // no agent is remembered for the key, or the affinity is off
	affinityKept  = "kept"  // to the agent that last did
	affinityMoved = "moved" // to another one
)

func affinityOutcome(last, chosen uuid.UUID) string {
	switch last {
	case uuid.Nil:
		return affinityNone
	case chosen:
		return affinityKept
	}
	return affinityMoved
}

// choice collects the agents that could take a run now; the zero value has none. needed marks a
// part that others need, apart the places busier each agent counts for any other run
// (agentplacement.go).
type choice struct {
	needed bool
	apart  map[uuid.UUID]int
	// open and restricted are the freest of the agents of each kind (B158).
	open, restricted, last *dispatchedAgent
	leastBusy              int
}

// consider adds an agent that takes the run; last is the one that last executed its key.
func (c *choice) consider(agent *dispatchedAgent, last uuid.UUID) {
	if (c.open == nil && c.restricted == nil) || c.busy(agent) < c.leastBusy {
		c.leastBusy = c.busy(agent)
	}
	if agent.restricted() {
		c.restricted = freer(c.restricted, agent, c.apart)
	} else {
		c.open = freer(c.open, agent, c.apart)
	}
	if agent.key == last {
		c.last = agent
	}
}

// busy are the agent's busy slots as this run counts them.
func (c *choice) busy(agent *dispatchedAgent) int { return agent.busySlots() + c.apart[agent.key] }

// keeps says whether the run goes back to the agent that last executed its key: a part that others
// need while that agent is quiet, any other while it is not more than affinitySlack busy slots
// above the emptiest.
func (c *choice) keeps() bool {
	if c.needed {
		return c.last.busySlots() <= quietPlaces
	}
	return c.busy(c.last)-c.leastBusy <= affinitySlack
}

// agent answers the one the run goes to, nil when none takes it: the last one, when it takes it
// and the run keeps to it, else the one with the most free slots.
func (c choice) agent() *dispatchedAgent {
	if c.last != nil && c.keeps() {
		return c.last
	}
	return c.freest()
}

// freest is the one of the two kinds' freest agents with more free slots, of equal ones the
// restricted one, which leaves an open agent's slot to the projects the restricted one does not
// take (B158). Across the kinds no place counts apart: it must not send a part to an open agent
// while restricted ones are free. Comparing the two winners, not each pair, keeps the choice
// independent of the order the agents are seen in.
func (c choice) freest() *dispatchedAgent {
	if c.open == nil || c.restricted != nil && c.restricted.freeSlots() >= c.open.freeSlots() {
		return c.restricted
	}
	return c.open
}
