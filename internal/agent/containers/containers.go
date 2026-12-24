// Package containers is the line between the agent and whatever runs its sandboxes (design B149):
// what the executor, the pool and the host need of it, so that none of them knows Docker's Engine
// API. internal/agent/engine is its implementation on that API.
//
// Implementations bound their own calls. A call that fails or is not answered is an error; only
// ErrNotFound and model.ErrImageMissing say that something is not there.
package containers

import (
	"context"
	"errors"
	"time"
)

// AgentLabel carries the agent's instance on everything a sandbox is made of (B90), so an
// implementation lists and watches what its own agent made and nothing else.
const AgentLabel = "builder.agent"

// ErrImageHome is StartContainer's word for an image whose home is more than a sandbox copies, in
// bytes, entries or depth of directories (B178): the same on every host, unlike a copy that failed.
var ErrImageHome = errors.New("the image's home is larger than a sandbox copies")

// ErrNotFound is InspectContainer's word for a container that does not exist.
var ErrNotFound = errors.New("no such container")

// Runtime is all the agent's host asks: the sandboxes, a health probe and the events.
type Runtime interface {
	Sandboxes
	// Ping fails while the runtime cannot be used: the agent's readiness (B101).
	Ping(ctx context.Context) error
	// Watch reports to tell until ctx is done and then returns ctx's error. Calls of tell do not
	// overlap. An ActivityMissed comes first, and again after every interruption of the reports:
	// whatever happened in between is unknown, and the agent inspects what it waits for (B88).
	// The agent's tell may take as long as those inspections.
	Watch(ctx context.Context, tell func(Event)) error
	// Close frees what the implementation holds open.
	Close() error
}

// Sandboxes is what one execution needs (B88, B90).
//
// No method returns an exit status: how a command ended is known from the runner inside the
// sandbox alone. A sandbox that ends without that word, evicted, killed for memory or removed
// under a running command, has therefore decided nothing about the run.
type Sandboxes interface {
	// Digest names the content behind reference as it is now (sha256:...), asked anew each time
	// (B91); model.ErrImageMissing when there is no such image.
	Digest(ctx context.Context, reference string) (string, error)
	// CreateNetwork and RemoveNetwork give a sandbox its own network and take it away. Removing
	// an absent one succeeds. Where networks are no objects of their own, both do nothing.
	CreateNetwork(ctx context.Context, name string, labels map[string]string) error
	RemoveNetwork(ctx context.Context, name string) error
	// CreateContainer prepares a sandbox without running anything of it. The id it returns is
	// the one the methods below and the events use. It refuses an image whose declared volumes
	// are in the sandbox's way (CheckImageVolumes).
	CreateContainer(ctx context.Context, spec ContainerSpec) (string, error)
	// StartContainer sets the sandbox's first process going. It does not return before that
	// process was started; it may have exited by then. It fails when that process could not be
	// executed.
	StartContainer(ctx context.Context, id string) error
	// KillContainer stops every process of the sandbox without a grace for the job; one that no
	// longer runs counts as killed. InspectContainer still answers for it afterwards: B88 reads
	// there whether memory ran out. Only a sandbox that no machine ever took, in which nothing
	// ran, may be gone instead.
	KillContainer(ctx context.Context, id string) error
	// RemoveContainer deletes the sandbox, running or not, by the id or the name it was created
	// under; an absent one counts as deleted. The agent deletes the sandbox's directories as soon
	// as this returns, so nothing may still be using them by then.
	RemoveContainer(ctx context.Context, id string) error
	// InspectContainer says how the container stands now, ErrNotFound if it does not exist.
	InspectContainer(ctx context.Context, id string) (ContainerState, error)
	// ListOwnContainers and ListOwnNetworks return everything that carries the agent's instance,
	// running or not: what a restarted agent has to clear away (B86).
	ListOwnContainers(ctx context.Context) ([]ContainerSummary, error)
	ListOwnNetworks(ctx context.Context) ([]NetworkSummary, error)
}

// ContainerSpec describes a sandbox to create. Besides what it names, every implementation gives
// it no capability and no way to gain privileges (model.AgentSandboxPolicy).
type ContainerSpec struct {
	Name string
	// Image is what Digest returned, so that what runs is what the run's key names (B74).
	// Reference is the name behind Image, with its repository: an implementation that gets its
	// images from a registry needs it.
	Image      string
	Reference  string
	Labels     map[string]string
	User       string   // uid:gid
	Entrypoint []string // process 1 and its arguments
	Env        []string // NAME=value, over the image's
	Mounts     []Mount
	// Home is what the sandbox writes at its home, none for the zero value: an implementation
	// whose containers write their own files elsewhere than the agent's volume fills Source, an
	// empty directory, with what the image has at Target, and mounts it there before the sandbox's
	// first process (B178). The Engine's containers write on their host's own disk and ignore it.
	Home      Mount
	Network   string  // a name given to CreateNetwork, or "none"
	CPUs      float64 // how many processors at most
	Memory    int64   // bytes; no swap on top
	Processes int64   // at most, where the implementation can bound them
	Tmpfs     int64   // bytes of memory-backed /tmp, 0 for none
}

// Mount shows a directory or file below the agent's data directory inside the sandbox (B80).
type Mount struct {
	Source   string // the path as the agent sees it
	Target   string
	ReadOnly bool
}

// ContainerState is InspectContainer's answer. Before the first start Running is false and
// FinishedAt is zero; after the end FinishedAt is set.
type ContainerState struct {
	Running bool
	// OOMKilled reports a kill for memory. Without the report there may still have been one.
	OOMKilled  bool
	FinishedAt time.Time
}

// NetworkSummary is a network found by ListOwnNetworks.
type NetworkSummary struct {
	Name   string
	Labels map[string]string
}

// ContainerSummary is a container found by ListOwnContainers.
type ContainerSummary struct {
	ID     string
	Name   string
	Labels map[string]string
}

// EventKind says which report an Event is.
type EventKind int

// The reports of Watch.
const (
	// ActivityMissed: reports may be missing; it names no container.
	ActivityMissed EventKind = iota + 1
	// ContainerExited: the container runs no more.
	ContainerExited
	// MemoryKill: a process was killed at the memory limit; this alone ends no container.
	MemoryKill
)

// Event is one report of Watch, Container the id CreateContainer returned.
type Event struct {
	Kind      EventKind
	Container string
}
