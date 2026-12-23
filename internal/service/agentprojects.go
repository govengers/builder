package service

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// An agent restricted to projects (B158) gets no work and no pool target of another one. Its
// projects are those of its connection's hello. takesProject is what every way to an agent asks:
// the route, the welcome's redelivery (refuseForeign) and every assign sent on the connection
// (sendAssign, deliverUnit), which the resume and the units after a build go through too. Work that
// is pinned to a connection which does not take its project ends errored and is never sent; a
// units run pinned to such a one ends before any unit of it is made (endForeignUnitRuns).

// targetsFor are the targets of the projects the agent takes: it pulls no other project's image.
func targetsFor(projects model.AgentProjects, targets []protocol.PoolTarget) []protocol.PoolTarget {
	return slices.DeleteFunc(slices.Clone(targets), func(target protocol.PoolTarget) bool { return !projects.Takes(target.ProjectName) })
}

// takesProject says whether the agent's connection takes work of the project.
func (a *dispatchedAgent) takesProject(project string) bool { return a.projects.Takes(project) }

// refuse gives an assignment of another project up instead of sending it: the connection counts as
// having it. The caller holds the mutex.
func (d *AgentDispatch) refuse(agent *dispatchedAgent, project string, end runEnd) {
	agent.delivered[end.run] = end.fence
	end.agent, end.summary = agent.key, model.SummaryForeignProject(project)
	if d.ctx != nil {
		go d.giveUp(d.ctx, end)
	}
}

// endForeignUnitRuns ends errored every units run pinned to the agent whose project its
// connection does not take, each once, and says whether there is one that has not ended yet. The
// caller holds the mutex.
func (d *AgentDispatch) endForeignUnitRuns(agent *dispatchedAgent) bool {
	ending := false
	for id, run := range d.unitRuns {
		if run.AgentID == nil || *run.AgentID != agent.key || agent.takesProject(run.Project) {
			continue
		}
		ending = true
		if !d.endingForeign[id] {
			d.endingForeign[id] = true
			go d.endForeignUnitRun(d.ctx, id, run.Project)
		}
	}
	return ending
}

// endForeignUnitRun writes the run's end; the feed's withdraw then settles what it holds.
func (d *AgentDispatch) endForeignUnitRun(ctx context.Context, id uuid.UUID, project string) {
	summary := model.SummaryForeignProject(project)
	we := wideevent.Begin(d.emitter, "run.give_up")
	defer we.Emit()
	we.UUID("run.id", id).String("run.summary", summary)
	_, err := retry(wideevent.NewContext(ctx, we), func() error {
		writing, release := d.hub.fence(ctx)
		defer release()
		attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
		defer cancel()
		_, err := d.runs.Finish(attempt, id, model.Outcome{Verdict: model.VerdictErrored, Summary: summary}, model.Stages{})
		return err
	}, finalError)
	switch {
	case err == nil:
		d.metrics.lost.WithLabelValues(lostReason(summary)).Inc()
		we.Success()
	case errors.Is(err, model.ErrConflict):
		we.Bool("run.give_up_moot", true).Success() // the run ended meanwhile
	default:
		we.Failure(err)
		d.mutex.Lock()
		delete(d.endingForeign, id) // the next offer tries again
		d.mutex.Unlock()
	}
}

// restricted says whether the agent takes only the projects it names; the caller holds the mutex.
func (a *dispatchedAgent) restricted() bool { return len(a.projects) > 0 }

// refuseForeign adds to a hello's decisions the end of every assignment the agent holds by the
// record whose project the hello does not take, so that no welcome delivers it. One the hello
// decided about already stays as decided.
func refuseForeign(projects model.AgentProjects, running []model.Run, units []model.Assignment, actions *helloActions) {
	names := map[uuid.UUID]string{}
	for _, run := range running {
		names[run.ID] = run.Project
	}
	for _, assignment := range heldBy(running, units) {
		name, known := names[assignment.Run]
		if !known || projects.Takes(name) || actions.excluded[assignment.ID] {
			continue
		}
		actions.giveUps = append(actions.giveUps, runEnd{
			run: assignment.ID, fence: assignment.Fence, summary: model.SummaryForeignProject(name), unit: assignment.Kind != model.AssignmentKindCommand,
		})
		actions.excluded[assignment.ID] = true
	}
}

// markUnknownProjects says of each listed agent which of its projects no project is. It reads the
// record, not the pool's targets, which a change of the projects reaches later than the list.
func (h *AgentHub) markUnknownProjects(ctx context.Context, agents []model.Agent) error {
	if !slices.ContainsFunc(agents, func(agent model.Agent) bool { return len(agent.Projects) > 0 }) {
		return nil
	}
	images, err := h.pool.projects.Images(ctx)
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
