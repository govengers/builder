package runner

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/runner/protocol"
)

// What the runner cannot read of its cgroup is unknown, never 0 (B148).
func TestTheRunnerReadsItsCgroup(t *testing.T) {
	t.Parallel()
	const unknown = protocol.Unknown
	absent := "\x00" // the file is not there
	for name, test := range map[string]struct {
		procs, events string
		expected      protocol.Evidence
	}{
		"alone, never killed":   {"1\n", "low 0\noom 0\noom_kill 0\n", protocol.Evidence{Processes: 1}},
		"two, one kill":         {"1\n9\n", "oom_kill 1\n", protocol.Evidence{Processes: 2, OOMKills: 1}},
		"no files":              {absent, absent, protocol.Evidence{Processes: unknown, OOMKills: unknown}},
		"no processes listed":   {"", "oom_kill 0\n", protocol.Evidence{Processes: unknown}},
		"no oom_kill":           {"1\n", "oom 0\noom_group_kill 0\n", protocol.Evidence{Processes: 1, OOMKills: unknown}},
		"a count that is none":  {"1\n", "oom_kill many\n", protocol.Evidence{Processes: 1, OOMKills: unknown}},
		"a count below nothing": {"1\n", "oom_kill -1\n", protocol.Evidence{Processes: 1, OOMKills: unknown}},
	} {
		directory := t.TempDir()
		for file, content := range map[string]string{"cgroup.procs": test.procs, "memory.events": test.events} {
			if content != absent {
				require.NoError(t, os.WriteFile(filepath.Join(directory, file), []byte(content), 0o600))
			}
		}
		require.Equal(t, test.expected, readEvidence(directory), name)
	}
	require.Equal(t, protocol.Evidence{Processes: unknown, OOMKills: unknown}, readEvidence(""), "told of no cgroup")
}
