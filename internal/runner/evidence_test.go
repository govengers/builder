package runner

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/cgroup"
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
		test.expected.Load = protocol.Load(cgroup.Uncounted())
		require.Equal(t, test.expected, readEvidence(directory, cgroup.Uncounted()), name)
	}
	require.Equal(t, protocol.UnreadEvidence(), readEvidence("", cgroup.Uncounted()), "told of no cgroup")
}

// The evidence carries what the cgroup counted since the command began (B133).
func TestTheRunnerCountsFromTheCommandsStart(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	write := func(usage string) {
		require.NoError(t, os.WriteFile(filepath.Join(directory, "cpu.stat"), []byte("usage_usec "+usage+"\n"), 0o600))
	}
	write("100")
	baseline := readCounters(directory)
	write("350")

	require.Equal(t, int64(250), readEvidence(directory, baseline).Load.UsageMicros)
}
