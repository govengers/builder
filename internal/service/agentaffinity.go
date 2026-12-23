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

// choice collects the agents that could take a run now; the zero value has none.
type choice struct {
	freest, last *dispatchedAgent
	leastBusy    int
}

// consider adds an agent that takes the run; last is the one that last executed its key.
func (c *choice) consider(agent *dispatchedAgent, last uuid.UUID) {
	if c.freest == nil || agent.busySlots() < c.leastBusy {
		c.leastBusy = agent.busySlots()
	}
	c.freest = freer(c.freest, agent)
	if agent.key == last {
		c.last = agent
	}
}

// agent answers the one the run goes to, nil when none takes it: the last one, when it takes it
// and is not more than affinitySlack busy slots above the emptiest, else the one with the most free slots.
func (c choice) agent() *dispatchedAgent {
	if c.last != nil && c.last.busySlots()-c.leastBusy <= affinitySlack {
		return c.last
	}
	return c.freest
}
