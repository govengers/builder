// Package containers is what the agent asks of the runtime that runs its sandboxes, in the agent's
// own words (design B149): the executor and the pool know no type of the runtime behind it.
// internal/agent/engine implements it on Docker's Engine API.
//
// Every call is bounded by the implementation. An answer that cannot be read and a runtime that
// does not answer are errors, never "it is gone".
package containers

import (
	"context"
	"errors"
	"time"
)

// AgentLabel names the agent instance that made a sandbox's resources (B90): a runtime lists and
// watches only its own instance's.
const AgentLabel = "builder.agent"

// ErrNotFound is an inspection of a container the runtime does not have (any more): an answer.
var ErrNotFound = errors.New("no such container")

// Runtime is the agent's runtime: its sandboxes, its health and its events.
type Runtime interface {
	Sandboxes
	// Ping asks the runtime whether it answers: a readiness check of the agent (B101).
	Ping(ctx context.Context) error
	// Watch tells what becomes of the instance's containers until ctx ends, whose error it
	// answers. Every time it starts to listen, the first time too, it tells EventGap: what came
	// before may be lost, and the caller inspects the containers it waits for (B88). tell is
	// called by one goroutine at a time, in order.
	Watch(ctx context.Context, tell func(Event)) error
	// Close releases the connections to the runtime.
	Close() error
}

// Sandboxes is what an execution asks of the runtime (B88, B90).
type Sandboxes interface {
	// Digest looks the image's id (sha256:...) up by its reference at every call (B91);
	// model.ErrImageMissing for an image the runtime lacks.
	Digest(ctx context.Context, reference string) (string, error)
	// CreateNetwork creates a sandbox's network under its name.
	CreateNetwork(ctx context.Context, name string, labels map[string]string) error
	// RemoveNetwork removes a network; one that is gone already is removed.
	RemoveNetwork(ctx context.Context, name string) error
	// CreateContainer creates the container, which does not run yet, and answers the id its
	// events and the calls below know it by.
	CreateContainer(ctx context.Context, spec ContainerSpec) (string, error)
	// StartContainer returns once the container's first process runs or has already ended.
	StartContainer(ctx context.Context, id string) error
	// KillContainer ends the container at once; one that ended already is killed.
	KillContainer(ctx context.Context, id string) error
	// RemoveContainer removes the container, by its id or its name, with what the runtime made
	// for it, running or not; one that is gone already is removed.
	RemoveContainer(ctx context.Context, id string) error
	// InspectContainer answers the container's state; ErrNotFound for one the runtime does not
	// have.
	InspectContainer(ctx context.Context, id string) (ContainerState, error)
	// ListOwnContainers and ListOwnNetworks list what carries the agent's instance label, running
	// or not: the leftovers a restarted agent removes (B86).
	ListOwnContainers(ctx context.Context) ([]ContainerSummary, error)
	ListOwnNetworks(ctx context.Context) ([]NetworkSummary, error)
}

// ContainerSpec is a sandbox's container (B90): created from the image Digest answered, with no
// capability, no new privileges and no health check (model.AgentSandboxPolicy).
type ContainerSpec struct {
	Name string
	// Image is the image's id Digest answered, never a reference (B74); Reference is the one it
	// was asked for, for a runtime whose machines fetch the image by its repository.
	Image      string
	Reference  string
	Labels     map[string]string
	User       string
	Entrypoint []string // the first process, PID 1
	Env        []string
	Mounts     []Mount
	Network    string // CreateNetwork's name, or "none"
	CPUs       float64
	Memory     int64 // without swap
	Processes  int64
	// Tmpfs is the size of the tmpfs at /tmp, 0 for none (B90).
	Tmpfs int64
}

// Mount is a host path below the agent's data directory in the container (B80: the agent mounts
// its paths at the host's paths).
type Mount struct {
	Source   string
	Target   string
	ReadOnly bool
}

// ContainerState is what the runtime says of a container. One that has not started yet neither
// runs nor has a FinishedAt.
type ContainerState struct {
	Running   bool
	OOMKilled bool // killed for memory, as the runtime tells it; false proves nothing
	// FinishedAt is when it ended, zero while it has not.
	FinishedAt time.Time
}

// NetworkSummary is one of the agent's own networks, as a listing names it.
type NetworkSummary struct {
	ID     string
	Name   string
	Labels map[string]string
}

// ContainerSummary is one of the agent's own containers, as a listing names it.
type ContainerSummary struct {
	ID     string
	Name   string
	Labels map[string]string
	State  string
}

// EventKind is what a Watch tells.
type EventKind int

// The events of a Watch.
const (
	EventGap         EventKind = iota + 1 // events may have been missed; Container is empty
	EventEnded                            // the container ended
	EventOutOfMemory                      // something in it was killed for memory; it may still run
)

// Event is one thing that became of a container, named by the id CreateContainer answered.
type Event struct {
	Kind      EventKind
	Container string
}
