package agent

import (
	"context"
	"slices"
	"time"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/agent/runs"
	"github.com/govengers/builder/internal/model"
)

// An agent restricted to projects (B158) holds to it itself: the server's routing is not trusted
// for it. It runs no assignment of another project and reads and pulls no other project's image.

// restricted is an Executor that refuses the assignments of the projects the agent does not take:
// nothing of one runs, and its run ends errored, never red (B14).
type restricted struct {
	runs.Executor

	projects model.AgentProjects
}

func (r restricted) Execute(ctx context.Context, assign protocol.Assign, started func(at time.Time)) runs.Execution {
	if !r.projects.Takes(assign.ProjectName) {
		return runs.Execution{Outcome: protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: model.SummaryForeignProject(assign.ProjectName)}}
	}
	return r.Executor.Execute(ctx, assign, started)
}

// takenTargets are the targets of the projects the agent takes.
func takenTargets(projects model.AgentProjects, targets []protocol.PoolTarget) []protocol.PoolTarget {
	return slices.DeleteFunc(slices.Clone(targets), func(target protocol.PoolTarget) bool { return !projects.Takes(target.ProjectName) })
}
