package execute

import (
	"errors"

	"github.com/govengers/builder/internal/cgroup"
	"github.com/govengers/builder/internal/runner/protocol"
)

// EvidenceSource says what a sandbox's cgroup counted (B88, B148). reported is the runner's word
// from `exited`; a figure that is not known is an error, never a 0.
type EvidenceSource interface {
	Processes(containerID string, reported protocol.Evidence) (int, error)
	OOMKills(containerID string, reported protocol.Evidence) (int64, error)
	// Baseline is what the cgroup counted before the job (B133).
	Baseline(containerID string) cgroup.Counters
	// Load is what the command counted, asked after `exited`.
	Load(containerID string, baseline cgroup.Counters, reported protocol.Evidence) cgroup.Counters
}

// hostEvidence reads the cgroup on the agent's host, out of the sandbox's reach: the runner's
// word is not asked.
type hostEvidence struct{ cgroups CgroupReader }

func (h hostEvidence) Processes(containerID string, _ protocol.Evidence) (int, error) {
	return h.cgroups.Processes(containerID)
}

func (h hostEvidence) OOMKills(containerID string, _ protocol.Evidence) (int64, error) {
	return h.cgroups.OOMKills(containerID)
}

func (h hostEvidence) Baseline(containerID string) cgroup.Counters {
	return h.cgroups.Load(containerID)
}

func (h hostEvidence) Load(containerID string, baseline cgroup.Counters, _ protocol.Evidence) cgroup.Counters {
	return h.cgroups.Load(containerID).Since(baseline)
}

// ErrNotReported is a figure the runner could not read of its cgroup.
var ErrNotReported = errors.New("the runner could not read this of its cgroup")

// RunnersWord is the evidence of a sandbox whose cgroup the agent cannot read, as a pod's: what
// the runner read of its own (B148).
type RunnersWord struct{}

// Processes of EvidenceSource.
func (RunnersWord) Processes(_ string, reported protocol.Evidence) (int, error) {
	if reported.Processes == protocol.Unknown {
		return 0, ErrNotReported
	}
	return reported.Processes, nil
}

// OOMKills of EvidenceSource.
func (RunnersWord) OOMKills(_ string, reported protocol.Evidence) (int64, error) {
	if reported.OOMKills == protocol.Unknown {
		return 0, ErrNotReported
	}
	return reported.OOMKills, nil
}

// Baseline of EvidenceSource: the runner takes its own, so there is none to keep.
func (RunnersWord) Baseline(string) cgroup.Counters { return cgroup.Uncounted() }

// Load of EvidenceSource: the runner counted from the job to the command's end.
func (RunnersWord) Load(_ string, _ cgroup.Counters, reported protocol.Evidence) cgroup.Counters {
	return cgroup.Counters(reported.Load)
}
