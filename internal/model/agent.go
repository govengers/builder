package model

import (
	"time"

	"github.com/google/uuid"
)

// Agent is an agent as the record knows it (B82): its key, the session and version of its
// process, its limits and slots as its hello declared them, the generation of its current
// connection and when that connected and, once it ended, disconnected. Written on connect and
// disconnect only; the free slots and the pool live in the agent's metrics.
type Agent struct {
	KeyID   uuid.UUID
	Name    string // the key's
	Session uuid.UUID
	Version string
	// Runtime is what the agent's sandboxes are made with (B150), of the newest hello this
	// server took; empty for an agent that has not said hello to it. The record does not hold it.
	Runtime string
	// Projects are the only projects that agent takes (B158), none for every project; of the same
	// hello, and UnknownProjects those among them the server has no project of.
	Projects        AgentProjects
	UnknownProjects []string
	// KeyProjects are what that session's key was bound to at its admission (B175).
	KeyProjects    KeyProjects
	Limits         AgentLimits
	Capacity       int
	Generation     int64
	ConnectedAt    time.Time
	DisconnectedAt *time.Time
	// ForgottenAt is when an admin declared the agent gone (B85), ForgottenSession its session then.
	ForgottenSession *uuid.UUID
	ForgottenAt      *time.Time
	// Pulling are the images the agent's newest pool report says it pulls or is to pull (B145).
	Pulling []string
	// NoRoom says that the agent offers no slot: its file system has too little free space.
	NoRoom bool
	// Unprepared says why the agent holds its slots back after sandboxes it could not prepare,
	// empty while it does not.
	Unprepared string
}

// Connected says whether the agent's current connection has not ended.
func (a Agent) Connected() bool { return a.DisconnectedAt == nil }

// AgentLimits are an agent's sandbox limits from its hello (B83: part of the execution policy).
type AgentLimits struct {
	CPUs        float64
	MemoryBytes int64
	Processes   int
	// TmpfsBytes is the tmpfs at /tmp of every sandbox, 0 for none (B90).
	TmpfsBytes int64
}

// AgentConnection is what a hello declares about the agent's process.
type AgentConnection struct {
	Session uuid.UUID
	Version string
	// GoArch is the agent's architecture and GoLevel its level (GOAMD64 or GOARM64) as its hello
	// names them (B130): part of its runs' execution policy (B74, B83).
	GoArch  string
	GoLevel string
	// Runtime is the runtime the hello names, empty for Docker (B150, AgentRuntime).
	Runtime  string
	Projects AgentProjects // the hello's (B158)
	// PartFiles says that the hello names the capability to give a sandbox its files (B168).
	PartFiles bool
	Limits    AgentLimits
	Capacity  int
	// Draining says that the agent drains (B153).
	Draining bool
	// NoRoom says that the agent offers no slot for lack of room.
	NoRoom bool
	// Unprepared is why the agent holds its slots back after failed preparations, empty while it
	// does not.
	Unprepared string
	// Holding are the runs the agent holds an outcome or a running sandbox of (B86): welcome does
	// not deliver them again. Abandoned are the runs it stopped for a lost leader (B85).
	Holding   []HeldRun
	Abandoned []HeldRun
	// Forgotten is the forget (its time) whose session this hello is (B85); nil for an ordinary
	// hello.
	Forgotten *time.Time
	// Scope is what the connection takes of its key's projects and Projects (B175): the server's,
	// set at the admission.
	Scope AgentScope
}

// AgentGeneration is one connection of an agent in the record: its key and generation.
type AgentGeneration struct {
	Key        uuid.UUID
	Generation int64
}

// HeldRun is a run an agent holds, with the fence of its assignment (B86) and, when it kept the
// run's outcome, its report of the run's end.
type HeldRun struct {
	Run   uuid.UUID
	Fence int64
	// LogBytes is how long the agent says its log of the run is (B89).
	LogBytes int64
	Verdict  *AgentVerdict
	// ResultsFollow says the verdict names unit results (B123): it is recorded from the finished
	// the agent sends again with them, never from the hello.
	ResultsFollow bool
}

// RunningOfAgentMaximum is how many of an agent's running runs one read of the record answers: a
// read that comes back with that many may not be all of them.
const RunningOfAgentMaximum = 1000

// NoRoomFor says whether connected agents would take new work of the project and none of them has
// room for it (B172). A draining agent, of capacity 0, takes none anyway.
func NoRoomFor(agents []Agent, project string) bool {
	without := false
	for _, agent := range agents {
		if agent.DisconnectedAt != nil || agent.Capacity == 0 || !NewAgentScope(agent.KeyProjects, agent.Projects).Takes(project) {
			continue
		}
		if !agent.NoRoom {
			return false
		}
		without = true
	}
	return without
}
