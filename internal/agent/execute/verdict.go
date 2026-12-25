// Package execute runs one assignment in a cold sandbox on the agent (design B86 to B90): the
// sandbox with the runner as PID 1, the job over the runner's socket, the evidence of its end and
// the verdict B88 decides from it, the outcome and release files.
package execute

import (
	"time"

	"github.com/govengers/builder/internal/model"
)

// The summaries of an agent's verdict that B88 names.
const (
	SummaryKilledForMemory = model.SummaryKilledForMemory
	SummaryRunnerEnded     = "the runner ended"
	SummaryMemoryMissing   = "the memory evidence is missing"
	SummaryDiskFull        = "the runner's disk was full during the run"
	SummaryWorkspacesFull  = "the runner's workspace mount (agent/sandboxes) was full during the run"
	SummaryEventsLost      = "the runtime's events were lost"
	SummaryNoExitedReport  = "the runner did not report the command's end"
	SummaryNoStartReport   = "the runner did not report the command's start"
	SummaryAgentStopped    = "the agent stopped"
)

// Evidence is what the agent established of a sandbox's end (B88).
type Evidence struct {
	// Failed is the runner's `failed`: the command did not start.
	Failed *string
	// Exited is the runner's `exited`; nil when the runner ended, its connection broke or its
	// container died before it, or it did not come within the grace and the drain's bound after
	// a stop (NoReport).
	Exited   *Exited
	NoReport bool
	// NoStart is a runner that answered the job with neither `started` nor `failed` in time.
	NoStart bool
	// TimedOut is the recipe's timeout counted from `started`, which the agent's stop followed.
	TimedOut bool
	Timeout  time.Duration
	// Memory is the read of memory.events after `exited`; RuntimeOOM the runtime's `oom` event
	// or OOMKilled; EventsLost a container whose end the agent could no longer establish.
	Memory     MemoryRead
	RuntimeOOM bool
	EventsLost bool
	// SlowPath says the end was established by B88's slow path: killed, its die awaited, inspected.
	SlowPath bool
	// Stopped is an agent that stops while the run executes (B86).
	Stopped bool
	// OutOfRoom is the summary of what the sandbox writes to and was out of room while the command
	// ran (B179), "" for nothing.
	OutOfRoom string
}

// Exited is the command's end as the runner reported it.
type Exited struct {
	Status int
}

// MemoryRead is the read of the sandbox's oom_kill counter after `exited` (B88).
type MemoryRead struct {
	// Read says the counter was read; OOMKills is its value then.
	Read     bool
	OOMKills int64
	// Gone says the read failed because the sandbox's cgroup is gone: the container ended.
	Gone bool
}

// Verdict decides a run's outcome from its evidence by B88's rule: nothing the sandbox prints
// decides, a counter that cannot be read is never green, one precedence names the summary, and
// a run that was out of room to write is never red (B179).
func Verdict(evidence Evidence) model.Outcome {
	switch {
	case evidence.Stopped:
		return errored(SummaryAgentStopped)
	case evidence.EventsLost:
		return errored(SummaryEventsLost)
	case evidence.Failed != nil:
		return errored("the command did not start: " + *evidence.Failed)
	case evidence.Exited == nil:
		if evidence.RuntimeOOM {
			return errored(SummaryKilledForMemory)
		}
		if evidence.NoReport {
			return errored(SummaryNoExitedReport)
		}
		if evidence.NoStart {
			return errored(SummaryNoStartReport)
		}
		return errored(SummaryRunnerEnded)
	}
	if summary, killed := memoryVerdict(evidence); killed {
		return errored(summary)
	}
	status := evidence.Exited.Status
	if evidence.OutOfRoom != "" && (evidence.TimedOut || status != 0) {
		return errored(evidence.OutOfRoom)
	}
	if evidence.TimedOut {
		timedOut := model.TimedOut(evidence.Timeout)
		if status != 0 {
			timedOut.ExitCode = &status // a red run's code is never 0 (B14)
		}
		return timedOut
	}
	if status == 0 {
		return model.Outcome{Verdict: model.VerdictGreen, ExitCode: &status}
	}
	return model.Outcome{Verdict: model.VerdictRed, ExitCode: &status}
}

// memoryVerdict is the memory evidence's say over a run that reported `exited`: a counter above 0,
// or the runtime's word, is "killed for memory"; a read that failed names the precedence's
// summary (the cgroup gone: the second kill's; else the evidence is missing).
func memoryVerdict(evidence Evidence) (string, bool) {
	memory := evidence.Memory
	switch {
	case memory.Read && memory.OOMKills > 0:
		return SummaryKilledForMemory, true
	case evidence.RuntimeOOM:
		return SummaryKilledForMemory, true
	case memory.Read:
		return "", false
	case memory.Gone:
		return SummaryRunnerEnded, true
	}
	return SummaryMemoryMissing, true
}

// errored is an `errored` outcome; the whole summary, any prefix included, is cut to one line of
// model.SummaryLine's bound, which Run.Finished requires.
func errored(summary string) model.Outcome {
	return model.Outcome{Verdict: model.VerdictErrored, Summary: model.SummaryLine(summary)}
}
