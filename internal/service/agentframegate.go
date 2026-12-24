package service

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// The one gate of an agent's frames (B175): a frame that names an assignment reaches the observer
// only if the connection's key allows the assignment's project, so no kind of frame asks that for
// itself, and one added later is held to it by the field alone. A connection of a key that takes
// every project passes unasked. The hub's link holds the answers, so the gate stands from the
// admission on, whatever the observer has or forgot of the connection; what it cannot tell, it
// refuses.
//
// The answers about the agent's own work are had without the record when its frames come: from
// what the server sends it (knowing) and, at its welcome, for what it holds. So a paused leader,
// which cannot read the key, takes those frames as it does any agent's (B81).

// framesAssignment is the assignment a text frame names, uuid.Nil for one that names none. A frame
// that does not read so names none: the observer's decoding refuses it.
func framesAssignment(frame []byte) uuid.UUID {
	var named struct {
		Assignment uuid.UUID `json:"assignment"`
	}
	if json.Unmarshal(frame, &named) != nil {
		return uuid.Nil
	}
	return named.Assignment
}

// logsAssignment is framesAssignment of a binary frame, the log bytes.
func logsAssignment(frame []byte) uuid.UUID {
	log, err := protocol.DecodeLog(frame)
	if err != nil {
		return uuid.Nil
	}
	return log.Assignment
}

// maximumUnknownFrames bounds the assignments the record does not have whose refusal a connection
// keeps: an agent invents them at will.
const maximumUnknownFrames = 1024

// allowsFrame is the gate, for a frame of the agent's connection of generation that names
// assignment (uuid.Nil: none). A key that could not be read closes the connection, so the agent
// dials again and says anew what was refused here. A paused leader keeps it (B81) and drops the
// frame, which then names none of the agent's own work.
func (h *AgentHub) allowsFrame(key uuid.UUID, generation int64, assignment uuid.UUID) bool {
	if assignment == uuid.Nil {
		return true
	}
	h.mutex.Lock()
	link, found := h.current[key]
	if !found || link.generation != generation {
		h.mutex.Unlock()
		return false
	}
	allowed, known := link.allowed[assignment]
	open := link.scope.KeyProjects() == nil
	h.mutex.Unlock()
	if open || known {
		return open || allowed
	}
	reading, cancel := context.WithTimeout(context.Background(), agentWriteTimeout)
	defer cancel()
	allowed, known, err := h.keys.AllowsAssignment(reading, key, assignment)
	if err == nil && allowed {
		h.rememberFrame(link, assignment, true, known)
		return true
	}
	we := wideevent.Begin(h.emitter, "agent.frame_refused")
	defer we.Emit()
	we.UUID("agent.key", key).UUID("assignment.id", assignment)
	if err != nil {
		if h.Admit() == nil {
			h.closeCurrent(key, protocol.CloseTryAgain, keyUncheckedReason)
		}
		we.Failure(err)
		return false
	}
	h.rememberFrame(link, assignment, false, known)
	we.Success()
	return false
}

// rememberFrame keeps the gate's answer for the connection: a change of the key's projects closes
// it, so the answer holds as long as the link does. known is false for an assignment the record
// does not have, of which only so many are kept.
func (h *AgentHub) rememberFrame(link *agentLink, assignment uuid.UUID, allowed, known bool) {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if !known {
		if link.unknown >= maximumUnknownFrames {
			return
		}
		link.unknown++
	}
	if link.allowed == nil {
		link.allowed = map[uuid.UUID]bool{}
	}
	link.allowed[assignment] = allowed
}

// knowing is an agent's connection as the observer drives it: what it is assigned over it passes
// the gate from then on, unasked.
type knowing struct {
	AgentConnection

	hub        *AgentHub
	key        uuid.UUID
	generation int64
}

// Send implements AgentConnection: an assign is known before the agent can name it.
func (c *knowing) Send(frame any) error {
	if assign, ok := frame.(protocol.Assign); ok {
		c.hub.knows(c.key, c.generation, assign)
	}
	return c.AgentConnection.Send(frame)
}

// knows keeps the gate's answers for what the agent is assigned, by the project the assign names.
func (h *AgentHub) knows(key uuid.UUID, generation int64, assigns ...protocol.Assign) {
	h.mutex.Lock()
	link, found := h.current[key]
	restricted := found && link.generation == generation && link.scope.KeyProjects() != nil
	h.mutex.Unlock()
	if !restricted {
		return
	}
	for _, assign := range assigns {
		h.rememberFrame(link, assign.Assignment, link.scope.KeyTakes(assign.ProjectName), true)
	}
}

// learnWelcome has the gate know, before the agent says anything, what its welcome assigns and what
// its hello says it holds.
func (h *AgentHub) learnWelcome(key uuid.UUID, generation int64, hello model.AgentConnection, welcome AgentWelcome) {
	h.knows(key, generation, welcome.Assignments...)
	for _, held := range hello.Holding {
		h.allowsFrame(key, generation, held.Run)
	}
}
