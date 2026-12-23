package runner

import (
	"os"
	"path/filepath"

	"github.com/govengers/builder/internal/cgroup"
	"github.com/govengers/builder/internal/runner/protocol"
)

// readCounters reads what the cgroup in directory counted (B133); all unknown without one.
func readCounters(directory string) cgroup.Counters {
	if directory == "" {
		return cgroup.Uncounted()
	}
	return cgroup.ReadCounters(func(name string) string {
		data, err := os.ReadFile(filepath.Join(directory, name)) //nolint:gosec // G304: the runner's own cgroup
		if err != nil {
			return ""
		}
		return string(data)
	})
}

// readEvidence reads the cgroup in directory (B148), with what it counted since baseline.
// Whatever cannot be read is protocol.Unknown, and so is a cgroup.procs that lists nobody: the
// reader is in its own cgroup.
func readEvidence(directory string, baseline cgroup.Counters) protocol.Evidence {
	evidence := protocol.UnreadEvidence()
	evidence.Load = protocol.Load(readCounters(directory).Since(baseline))
	if directory == "" {
		return evidence
	}
	if procs, err := os.ReadFile(filepath.Join(directory, cgroup.ProcessesFile)); err == nil { //nolint:gosec // G304: the runner's own cgroup
		if count := cgroup.Processes(procs); count > 0 {
			evidence.Processes = count
		}
	}
	if events, err := os.ReadFile(filepath.Join(directory, cgroup.EventsFile)); err == nil { //nolint:gosec // G304: the runner's own cgroup
		if kills, err := cgroup.OOMKills(events); err == nil {
			evidence.OOMKills = kills
		}
	}
	return evidence
}
