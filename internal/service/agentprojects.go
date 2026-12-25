package service

import (
	"context"
	"slices"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// An agent restricted to projects gets no work and no pool target of another one. They are those
// of its connection's scope: what its hello names (B158) within what its key is bound to (B175). takesProject is what every way to an agent asks:
// the route, the welcome's redelivery (refuseForeign) and every assign sent on the connection
// (sendAssign, deliverUnit), which the resume and the units after a build go through too. Work that
// is pinned to a connection which does not take its project ends errored and is never sent; a
// units run pinned to such a one ends before any unit of it is made (endForeignUnitRuns).

// targetsFor are the targets of the projects the agent takes: it pulls no other project's image.
func targetsFor(scope model.AgentScope, targets []protocol.PoolTarget) []protocol.PoolTarget {
	return slices.DeleteFunc(slices.Clone(targets), func(target protocol.PoolTarget) bool { return !scope.Takes(target.ProjectName) })
}

// takesProject says whether the agent's connection takes work of the project.
func (a *dispatchedAgent) takesProject(project string) bool { return a.scope.Takes(project) }

// refuse gives an assignment of another project up instead of sending it: the connection counts as
// having it. The caller holds the mutex.
func (d *AgentDispatch) refuse(agent *dispatchedAgent, project string, end runEnd) {
	agent.delivered[end.run] = end.fence
	end.agent, end.summary = agent.key, model.SummaryForeignProject(project)
	if d.ctx != nil {
		go d.giveUp(d.leadingContext(), end)
	}
}

// restricted says whether the agent takes less than every project; the caller holds the mutex.
func (a *dispatchedAgent) restricted() bool { return a.scope.Restricted() }

// projectsOfRuns names the project of each run the agent may hold work of: its own runs as read,
// and every units run, whose units any agent holds (B143).
func (d *AgentDispatch) projectsOfRuns(read []model.Run) map[uuid.UUID]string {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	names := map[uuid.UUID]string{}
	for id, run := range d.unitRuns {
		names[id] = run.Project
	}
	for _, run := range read {
		names[run.ID] = run.Project
	}
	return names
}

// refuseForeign adds to a hello's decisions the end of every assignment the agent holds by the
// record whose run's project, as names say, the scope does not take, so that no welcome delivers
// it. One the hello decided about already stays as decided.
func refuseForeign(scope model.AgentScope, names map[uuid.UUID]string, held []model.Assignment, actions *helloActions) {
	for _, assignment := range held {
		name, known := names[assignment.Run]
		if !known || scope.Takes(name) || actions.excluded[assignment.ID] {
			continue
		}
		actions.giveUps = append(actions.giveUps, runEnd{
			run: assignment.ID, fence: assignment.Fence, summary: model.SummaryForeignProject(name), unit: assignment.Kind != model.AssignmentKindCommand,
		})
		actions.excluded[assignment.ID] = true
	}
}

// refuseByKey gives up every held assignment of a project the connection's key does not allow
// (B175), one the hello brought an outcome of included: what the key excludes the agent cannot
// judge either, which the write of a verdict holds to (model.ErrKeyExcludes). A project names does
// not say is none the key allows.
func refuseByKey(scope model.AgentScope, names map[uuid.UUID]string, held []model.Assignment, actions *helloActions) {
	for _, assignment := range held {
		name := names[assignment.Run]
		if scope.KeyTakes(name) {
			continue
		}
		if !slices.ContainsFunc(actions.giveUps, func(end runEnd) bool { return end.run == assignment.ID }) {
			actions.giveUps = append(actions.giveUps, runEnd{
				run: assignment.ID, fence: assignment.Fence, summary: model.SummaryForeignProject(name), unit: assignment.Kind != model.AssignmentKindCommand,
			})
		}
		actions.excluded[assignment.ID] = true
	}
}

// withinKey is frame, about a run the agent named, without what its key does not allow to be told
// (B175): of another project the run is as unknown as one the record does not have.
func withinKey(scope model.AgentScope, run model.Run, frame protocol.Settled) protocol.Settled {
	if !scope.KeyTakes(run.Project) {
		frame.State, frame.Promote = "", false
	}
	return frame
}

// withinScope is the pool report without the projects the connection does not take: nothing may
// read an image an agent names for a project it is not allowed (B74, B175). A project the targets
// do not name yet is taken only by an agent that takes every project.
func (h *AgentHub) withinScope(scope model.AgentScope, pool protocol.Pool) protocol.Pool {
	if !scope.Restricted() {
		return pool
	}
	targets, _ := h.pool.Targets()
	pool.Projects = slices.DeleteFunc(slices.Clone(pool.Projects), func(reported protocol.PoolProject) bool {
		named := slices.IndexFunc(targets, func(target protocol.PoolTarget) bool { return target.Project == reported.Project })
		return named < 0 || !scope.Takes(targets[named].ProjectName)
	})
	return pool
}

// markUnknownProjects says of each listed agent which of its projects no project is. It reads the
// record, not the pool's targets, which a change of the projects reaches later than the list.
func (h *AgentHub) markUnknownProjects(ctx context.Context, agents []model.Agent) error {
	if !slices.ContainsFunc(agents, func(agent model.Agent) bool { return len(agent.Projects) > 0 }) {
		return nil
	}
	images, err := h.pool.projects.ImagesEachPageWithin(ctx, withinAttempt)
	if err != nil {
		return err
	}
	for index := range agents {
		agents[index].UnknownProjects = slices.DeleteFunc(slices.Clone(agents[index].Projects), func(name string) bool {
			return slices.ContainsFunc(images, func(image model.ProjectImage) bool { return image.Name == name })
		})
	}
	return nil
}

// UnknownProjects are the names among projects that no project has, as the pool's targets know
// them: every project runs an image, so each is among them. An unknown name is no error (the
// project may come later), but it is said.
func (h *AgentHub) UnknownProjects(projects model.AgentProjects) []string {
	targets, _ := h.pool.Targets()
	return slices.DeleteFunc(slices.Clone(projects), func(name string) bool {
		return slices.ContainsFunc(targets, func(target protocol.PoolTarget) bool { return target.ProjectName == name })
	})
}
