package service

import "github.com/google/uuid"

// A part that others need (model.PartFiles.Prepares) holds all of them up, and it takes the longer
// the more runs share its agent's processors. So it is placed for itself, and the others make way
// (B155).
const (
	// quietPlaces is how many busy places the agent that last executed such a part may have and
	// still be preferred for it.
	quietPlaces = 1
	// neededPlaces is how many places busier every other run counts an agent for each part others
	// need that runs there.
	neededPlaces = 4
)

// writtenTo is the writing entry of the run's assignment to the agent.
func (w waitingRun) writtenTo(agent uuid.UUID) dispatched {
	return dispatched{agent: agent, project: w.project, prepares: w.prepares}
}

// placesApart is how many places busier than it is each agent counts for a run that no other
// needs: neededPlaces for each needed part that executes there or is being assigned to it. It only
// ranks the agents: one with a free slot takes a run however high it counts. The caller holds the
// mutex.
func (d *AgentDispatch) placesApart() map[uuid.UUID]int {
	apart := map[uuid.UUID]int{}
	for id, run := range d.commands {
		if run.Files.Prepares {
			apart[d.running[id].agent] += neededPlaces
		}
	}
	for id, written := range d.writing {
		if _, running := d.running[id]; !running && written.prepares {
			apart[written.agent] += neededPlaces
		}
	}
	return apart
}
