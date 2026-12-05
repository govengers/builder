package execute_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/execute"
)

// The sandbox's cgroup is read at its systemd scope: the processes are counted, oom_kill is read,
// and a cgroup that is gone says so (B88).
func TestTheCgroupIsReadAtItsScope(t *testing.T) {
	t.Parallel()
	cgroups := execute.Cgroups{Root: t.TempDir()}
	scope := cgroups.Path("abc")
	require.Equal(t, filepath.Join(cgroups.Root, "system.slice", "docker-abc.scope"), scope)
	require.NoError(t, os.MkdirAll(scope, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(scope, "cgroup.procs"), []byte("0\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(scope, "memory.events"), []byte("low 0\nhigh 0\nmax 4\noom 1\noom_kill 1\noom_group_kill 0\n"), 0o600))

	processes, err := cgroups.Processes("abc")
	require.NoError(t, err)
	require.Equal(t, 1, processes, "a pid the agent cannot see reads 0, and counts")
	kills, err := cgroups.OOMKills("abc")
	require.NoError(t, err)
	require.Equal(t, int64(1), kills)

	_, err = cgroups.OOMKills("gone")
	require.ErrorIs(t, err, execute.ErrCgroupGone)
	require.NoError(t, os.WriteFile(filepath.Join(scope, "memory.events"), []byte("oom 1\n"), 0o600))
	_, err = cgroups.OOMKills("abc")
	require.Error(t, err)
	require.NotErrorIs(t, err, execute.ErrCgroupGone, "a cgroup that is there but unreadable is missing evidence")
}
