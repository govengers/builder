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
//
// The kind of agent that takes the run, restricted or open (B158), is chosen by the agents' slots
// as they are: the places apart and the quiet of a needed part only choose among the agents of
// that kind, so they never cost the projects a restricted agent does not take an open slot.
type choice struct {
	needed           bool
	apart            map[uuid.UUID]int
	open, restricted kind
	last             *dispatchedAgent
	// idlest are the busy slots of the emptiest agent of either kind.
	idlest int
}

// kind are the agents of one kind that could take a run.
type kind struct {
	// freest has the most free slots, each less the places apart counts it busier; most are the
	// free slots of the one that has the most as they are.
	freest *dispatchedAgent
	most   int
	// leastBusy are the busy slots of the emptiest, as the run counts them.
	leastBusy int
}

// consider adds an agent that takes the run; last is the one that last executed its key.
func (c *choice) consider(agent *dispatchedAgent, last uuid.UUID) {
	if c.open.freest == nil && c.restricted.freest == nil || agent.busySlots() < c.idlest {
		c.idlest = agent.busySlots()
	}
	among := c.of(agent.restricted())
	if among.freest == nil || c.busy(agent) < among.leastBusy {
		among.leastBusy = c.busy(agent)
	}
	among.most = max(among.most, agent.freeSlots())
	among.freest = freer(among.freest, agent, c.apart)
	if agent.key == last {
		c.last = agent
	}
}

func (c *choice) of(restricted bool) *kind {
	if restricted {
		return &c.restricted
	}
	return &c.open
}

// busy are the agent's busy slots as this run counts them.
func (c *choice) busy(agent *dispatchedAgent) int { return agent.busySlots() + c.apart[agent.key] }

// takesRestricted says which kind takes the run: that of the last agent while it is not more than
// affinitySlack busy slots above the emptiest, else the one with the agent of the most free
// slots, of equal ones the restricted one, which leaves an open agent's slot to the projects the
// restricted one does not take.
func (c *choice) takesRestricted() bool {
	if c.last != nil && c.last.busySlots()-c.idlest <= affinitySlack {
		return c.last.restricted()
	}
	return c.restricted.freest != nil && (c.open.freest == nil || c.restricted.most >= c.open.most)
}

// keeps says whether the run goes back to the agent that last executed its key, among those of its
// kind: a part that others need while that agent is quiet or no other has more free slots, any
// other while it is not more than affinitySlack busy slots above the emptiest.
func (c *choice) keeps(among *kind) bool {
	if c.needed {
		return c.last.busySlots() <= quietPlaces || c.last.freeSlots() >= among.most
	}
	return c.busy(c.last)-among.leastBusy <= affinitySlack
}

// agent answers the one the run goes to, nil when none takes it: of the kind that takes it the
// last one, when the run keeps to it, else the one with the most free slots.
func (c choice) agent() *dispatchedAgent {
	restricted := c.takesRestricted()
	among := c.of(restricted)
	if c.last != nil && c.last.restricted() == restricted && c.keeps(among) {
		return c.last
	}
	return among.freest
}
