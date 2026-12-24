package service

import (
	"context"
	"encoding/json"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
)

// The one gate of an agent's frames (B175): a frame that names an assignment reaches the observer
// only if the connection's key allows the assignment's project, so no kind of frame asks that for
// itself, and one added later is held to it by the field alone. A connection of a key that takes
// every project passes unasked. The hub's link holds the answers, so the gate stands from the
// admission on, whatever the observer has or forgot of the connection; what it cannot tell, it
// refuses.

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
// dials again and says anew what was refused here; a paused leader keeps it (B81) and does so once
// it leads again (sayAgain).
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
		h.refuseUnread(key, link)
		we.Failure(err)
		return false
	}
	h.rememberFrame(link, assignment, false, known)
	we.Success()
	return false
}

// refuseUnread ends what the gate could not ask for: the connection, or, while the server is
// paused, the frame alone, marked for sayAgain. Marked first: whoever still finds the server paused
// has a resume, and its sayAgain, ahead.
func (h *AgentHub) refuseUnread(key uuid.UUID, link *agentLink) {
	h.mutex.Lock()
	link.unsaid = true
	h.mutex.Unlock()
	if h.Admit() == nil {
		h.closeCurrent(key, protocol.CloseTryAgain, keyUncheckedReason)
	}
}

// sayAgain closes, once the server leads again, every connection a frame of which was dropped
// unchecked meanwhile: the agent dials again and says it anew.
func (h *AgentHub) sayAgain() {
	h.mutex.Lock()
	var links []*agentLink
	for _, link := range h.current {
		if link.unsaid {
			links = append(links, link)
		}
	}
	h.mutex.Unlock()
	leadAnew(links)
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
