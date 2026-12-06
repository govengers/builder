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
	KeyID          uuid.UUID
	Name           string // the key's
	Session        uuid.UUID
	Version        string
	Limits         AgentLimits
	Capacity       int
	Generation     int64
	ConnectedAt    time.Time
	DisconnectedAt *time.Time
	// ForgottenAt is when an admin declared the agent gone (B85), ForgottenSession its session then.
	ForgottenSession *uuid.UUID
	ForgottenAt      *time.Time
}

// Connected says whether the agent's current connection has not ended.
func (a Agent) Connected() bool { return a.DisconnectedAt == nil }

// AgentLimits are an agent's sandbox limits from its hello (B83: part of the execution policy).
type AgentLimits struct {
	CPUs        float64
	MemoryBytes int64
	Processes   int
}

// AgentArchitecture is the Go architecture a hello names (B130): GOARCH and its level, GOAMD64's on
// amd64 or GOARM64's on arm64.
type AgentArchitecture struct {
	GoArch string
	Level  string
}

// AgentConnection is what a hello declares about the agent's process.
type AgentConnection struct {
	Session      uuid.UUID
	Version      string
	Architecture AgentArchitecture
	Limits       AgentLimits
	Capacity     int
	// Holding are the runs the agent holds an outcome or a running sandbox of (B86): welcome does
	// not deliver them again. Abandoned are the runs it stopped for a lost leader (B85).
	Holding   []HeldRun
	Abandoned []HeldRun
	// Forgotten is the forget (its time) whose session this hello is (B85); nil for an ordinary
	// hello.
	Forgotten *time.Time
}

// AgentGeneration is one connection of an agent in the record: its key and generation.
type AgentGeneration struct {
	Key        uuid.UUID
	Generation int64
}

// HeldRun is a run an agent holds, with the fence of its assignment (B86) and, when it kept the
// run's outcome, its report of the run's end.
type HeldRun struct {
	Run     uuid.UUID
	Fence   int64
	Verdict *AgentVerdict
	// ResultsFollow says the verdict names unit results (B123): it is recorded from the finished
	// the agent sends again with them, never from the hello.
	ResultsFollow bool
}
