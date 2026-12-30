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
func (w waitingRun) writtenTo(agent *dispatchedAgent) dispatched {
	return dispatched{agent: agent.key, session: agent.session, project: w.project, prepares: w.prepares, yields: w.yields}
}

// placesApart is how many places busier than it is each agent counts for a run that no other
// needs: neededPlaces for each needed part that executes on its connected session or is being
// assigned to it, but for one that ended while it was written. It only ranks the agents: one with a
// free slot takes a run however high it counts. The caller holds the mutex.
func (d *AgentDispatch) placesApart() map[uuid.UUID]int {
	apart := map[uuid.UUID]int{}
	add := func(key, session uuid.UUID) {
		// A former session's part is being given up: the agent that restarted does not run it.
		if agent, connected := d.agents[key]; connected && agent.session == session {
			apart[key] += neededPlaces
		}
	}
	for id, run := range d.commands {
		if run.Files.Prepares && !run.Last && run.Assignment != nil { // one that goes last pushes no other away (B174)
			add(d.running[id].agent, run.Assignment.Session)
		}
	}
	for id, written := range d.writing {
		if _, running := d.running[id]; !running && !d.ended[id] && written.prepares && !written.yields {
			add(written.agent, written.session)
		}
	}
	return apart
}
