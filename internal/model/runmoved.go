package model

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// A command run whose sandbox an agent could not prepare goes to another agent, once: its command
// never started, so nothing runs twice. The run is queued again with its assignment given up, its
// fence raised, and the assignment keeps what happened, through the next one too.

// movedFenceSteps are the fences a move takes: the given up assignment's and the next agent's.
const movedFenceSteps = 2

// Moved is why a run left its first agent.
type Moved struct {
	// Agent is the agent that could not prepare the run's sandbox, Name its key's name and Reason
	// its verdict's summary.
	Agent  uuid.UUID `json:"agent"`
	Name   string    `json:"name"`
	Reason string    `json:"reason"`
}

// Moved is why the run left its first agent, nil for one that did not.
func (r Run) Moved() *Moved {
	if r.Assignment == nil {
		return nil
	}
	return r.Assignment.Moved
}

// MayMove says whether the run of an agent's report that its sandbox could not be prepared may go
// to another agent: a command run on that assignment which did not move before.
func (r Run) MayMove(agent uuid.UUID, fence int64) bool {
	return r.heldBy(agent, fence) && r.Assignment.Kind == AssignmentKindCommand && r.Assignment.ID == r.ID && r.Moved() == nil
}

// MoveOff answers the run queued again for another agent than moved names, which held it with
// fence and could not prepare its sandbox. It keeps its place in the queue; its slot is granted
// anew. A run that may not move is ErrConflict.
func (r Run) MoveOff(moved Moved, fence int64) (Run, error) {
	if !r.MayMove(moved.Agent, fence) {
		return Run{}, fmt.Errorf("move run %s of fence %d off agent %s: it is %s with fence %d: %w",
			r.ID, fence, moved.Agent, r.State, r.Fence(), ErrConflict)
	}
	queued, err := r.moved(RunStateQueued)
	if err != nil {
		return Run{}, err
	}
	given := *r.Assignment
	given.Fence, given.State = fence+1, AssignmentStateGivenUp
	given.Outcome = Outcome{Verdict: VerdictErrored, Summary: moved.Reason}
	given.Moved = &moved
	moved.Name = r.AgentName
	queued.Assignment = &given
	queued.Stages.SlotGranted = nil
	return queued, nil
}

// BothReasons is the summary of a moved run whose second agent failed it too: what that one says
// and what the first one said, each cut to half the summary's bound.
func BothReasons(second string, first Moved) string {
	return SummaryLine(cut(second, maximumReasonBytes) + "; first on " + first.Name + ": " + cut(first.Reason, maximumReasonBytes))
}

// maximumReasonBytes leaves a summary of two reasons room for both.
const maximumReasonBytes = 220

func cut(line string, maximum int) string {
	if len(line) <= maximum {
		return line
	}
	return strings.ToValidUTF8(line[:maximum], "")
}
