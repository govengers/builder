package execute

import (
	"context"

	"github.com/govengers/builder/internal/agent/engine"
)

// Runtime is what an execution asks of the container runtime (B88, B90): the agent's Engine API
// client (internal/agent/engine) in production. Every call is bounded by the client.
type Runtime interface {
	// Digest looks the image's id up by its reference at every call (B91); model.ErrImageMissing
	// for an image the runtime lacks.
	Digest(ctx context.Context, reference string) (string, error)
	CreateNetwork(ctx context.Context, name string, labels map[string]string) error
	RemoveNetwork(ctx context.Context, name string) error
	// CreateContainer creates the container and answers its full id.
	CreateContainer(ctx context.Context, spec engine.ContainerSpec) (string, error)
	StartContainer(ctx context.Context, id string) error
	KillContainer(ctx context.Context, id string) error
	// RemoveContainer removes the container with its anonymous volumes, running or not.
	RemoveContainer(ctx context.Context, id string) error
	InspectContainer(ctx context.Context, id string) (engine.ContainerState, error)
	// ListOwnContainers and ListOwnNetworks list what carries the agent's instance label, running
	// or not: the leftovers a restarted agent removes (B86).
	ListOwnContainers(ctx context.Context) ([]engine.ContainerSummary, error)
	ListOwnNetworks(ctx context.Context) ([]engine.NetworkSummary, error)
	// CgroupDriver answers the runtime's cgroup driver and cgroup version (B88's start check).
	CgroupDriver(ctx context.Context) (driver, version string, err error)
	// CreateOverlayVolume, RemoveVolume and ListOwnVolumes are the overlay caches' volumes (B94),
	// listed among the leftovers (B86); RunOneShot runs the trash's one-shot container (B101).
	CreateOverlayVolume(ctx context.Context, name string, labels map[string]string, overlay engine.Overlay) error
	RemoveVolume(ctx context.Context, name string) error
	ListOwnVolumes(ctx context.Context) ([]engine.VolumeSummary, error)
	RunOneShot(ctx context.Context, shot engine.OneShot) (int64, error)
}

var _ Runtime = (*engine.Engine)(nil)
