package execute

import (
	"context"

	"github.com/govengers/builder/internal/agent/containers"
)

// Runtime is what an execution asks of the agent's runtime (B149).
type Runtime = containers.Sandboxes

// CgroupHost is a runtime whose sandboxes' cgroups lie on the agent's host, where the agent reads
// its evidence (B88): ProveCgroups asks it at the agent's start.
type CgroupHost interface {
	// CgroupDriver answers the runtime's cgroup driver and cgroup version.
	CgroupDriver(ctx context.Context) (driver, version string, err error)
}
