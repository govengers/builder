package containers_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/containers"
)

// An image's volume may not overlap the kernel's file systems or a mount of the sandbox, from
// above or from below; any other place is its own.
func TestAnImagesVolumeMayNotOverlapWhatTheSandboxNeeds(t *testing.T) {
	t.Parallel()
	spec := containers.ContainerSpec{Mounts: []containers.Mount{{Target: "/workspace"}, {Target: "/opt/builder/builder"}}, Tmpfs: 1}
	for _, volume := range []string{"/", "/sys", "/sys/fs/cgroup", "/proc/", "dev/shm", "/workspace", "/workspace/out", "/opt", "/tmp/x"} {
		require.ErrorIs(t, containers.CheckImageVolumes([]string{"/data", volume}, spec), containers.ErrVolumeInTheWay, volume)
	}
	require.NoError(t, containers.CheckImageVolumes([]string{"/data", "/system", "/workspaces", "/var/lib/postgresql/data"}, spec))
	require.NoError(t, containers.CheckImageVolumes([]string{"/tmp"}, containers.ContainerSpec{}), "no tmpfs to cover")
	require.NoError(t, containers.CheckImageVolumes(nil, spec))
}

// The links most images carry are followed: a volume below /var/run lies below /run, and one at
// /var/lock below /run/lock; a name that only begins like them is its own (B90).
func TestAVolumeBehindAWellKnownLinkIsInTheWayOfWhatTheLinkReaches(t *testing.T) {
	t.Parallel()
	spec := containers.ContainerSpec{Mounts: []containers.Mount{{Target: "/run/builder"}, {Target: "/run/lock/agent"}}}
	for _, volume := range []string{"/var/run", "/var/run/builder", "/var/lock", "/var/lock/agent/x"} {
		require.ErrorIs(t, containers.CheckImageVolumes([]string{volume}, spec), containers.ErrVolumeInTheWay, volume)
	}
	require.NoError(t, containers.CheckImageVolumes([]string{"/var/running", "/var/run/other", "/var/lib"}, spec))
}
