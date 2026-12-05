package execute

import (
	"context"
	"time"
)

// Runtime is what an execution asks of the container runtime (B88, B90), the agent's Engine API
// client (internal/agent/engine) in production. Every call is bounded by the client.
type Runtime interface {
	CreateNetwork(ctx context.Context, name string, labels map[string]string) error
	RemoveNetwork(ctx context.Context, name string) error
	// CreateContainer creates the container and answers its full id.
	CreateContainer(ctx context.Context, spec ContainerSpec) (string, error)
	StartContainer(ctx context.Context, id string) error
	KillContainer(ctx context.Context, id string) error
	// RemoveContainer removes the container with its anonymous volumes, running or not.
	RemoveContainer(ctx context.Context, id string) error
	InspectContainer(ctx context.Context, id string) (ContainerState, error)
}

// ContainerSpec is a sandbox's container (B90): created from the image's id the runtime answered,
// never its reference (B74, B91), with the runner as its entry point.
type ContainerSpec struct {
	Name       string
	Image      string // the image's id (sha256:...)
	Labels     map[string]string
	User       string
	Entrypoint []string
	Env        []string
	Mounts     []Mount
	Network    string
	CPUs       float64
	Memory     int64 // and its swap: the same bound
	Processes  int64
}

// Mount is a bind mount of a host path below the data directory.
type Mount struct {
	Source   string
	Target   string
	ReadOnly bool
}

// ContainerState is what the runtime says of a container: whether it runs, whether the kernel
// killed it for memory, and when it ended.
type ContainerState struct {
	Running    bool
	OOMKilled  bool
	FinishedAt time.Time
}
