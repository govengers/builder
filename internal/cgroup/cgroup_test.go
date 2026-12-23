package cgroup_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cgroup"
)

func TestProcessesCountsTheLines(t *testing.T) {
	t.Parallel()
	for procs, expected := range map[string]int{"": 0, "\n": 0, "1\n": 1, "0\n0\n": 2, "1\n42": 2} {
		assert.Equal(t, expected, cgroup.Processes([]byte(procs)), "%q", procs)
	}
}

func TestOOMKillsIsACountOrAnError(t *testing.T) {
	t.Parallel()
	kills, err := cgroup.OOMKills([]byte("low 0\noom 3\noom_kill 2\noom_group_kill 7\n"))
	require.NoError(t, err)
	assert.Equal(t, int64(2), kills)
	for _, events := range []string{"", "oom 1\n", "oom_group_kill 1\n", "oom_kill many\n", "oom_kill -1\n", "oom_kill\n"} {
		_, err := cgroup.OOMKills([]byte(events))
		assert.Error(t, err, "%q", events)
	}
}
