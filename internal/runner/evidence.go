package runner

import (
	"os"
	"path/filepath"

	"github.com/govengers/builder/internal/cgroup"
	"github.com/govengers/builder/internal/runner/protocol"
)

// readEvidence reads the cgroup in directory (B148). Whatever cannot be read is
// protocol.Unknown, and so is a cgroup.procs that lists nobody: the reader is in its own cgroup.
func readEvidence(directory string) protocol.Evidence {
	evidence := protocol.Evidence{Processes: protocol.Unknown, OOMKills: protocol.Unknown}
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
