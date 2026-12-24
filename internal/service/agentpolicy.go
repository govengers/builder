package service

import (
	"cmp"
	"context"
	"slices"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// AgentExecutionPolicy answers the execution policy of an agent's runs (B74, B83) from the agent's
// hello: the agent's sandbox (model.AgentSandboxPolicy: its version, architecture, limits and fixed
// settings), the leader's bounds of a workspace,
// which its welcome names to every agent (B82), the agent's log bounds (runlog's, which the agent
// takes unchanged) and the caches. A command recipe's run has no Go environment, as M1's (#186's
// one shape); a units run's adds it with W11.
func AgentExecutionPolicy(bounds model.TreeBounds) func(agent model.AgentConnection) string {
	return func(agent model.AgentConnection) string {
		return model.ExecutionPolicy{
			Sandbox: model.AgentSandboxPolicy(agent), WorkspaceBytes: bounds.MaximumBytes, WorkspaceFiles: bounds.MaximumFiles,
			LogHead: runlog.HeadBytes, LogTail: runlog.TailBytes, Caches: model.SandboxCaches,
		}.Fingerprint()
	}
}

// policyOf is the policy of an agent's runs from its hello.
func (h *AgentHub) policyOf(agent model.AgentConnection) string { return h.policy(agent) }

// AgentPolicy answers the execution policy of the runs of the agent's current connection, empty
// without one (B74, B83).
func (h *AgentHub) AgentPolicy(key uuid.UUID) string {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	if link, found := h.current[key]; found {
		return link.policy
	}
	return ""
}

// mayTakeAny is the one rule of who may take a unit of run (B143): a connected agent that
// executes under the policy of the run's build and holds the run's image, as whole runs are routed,
// at exactly the digest the build ran. A run whose digest the dispatch does not know yet goes to
// none. All the agents are asked in one hold of the mutex, under which reports and policies change:
// an image that moves from one to another meanwhile is never seen with neither.
func (h *AgentHub) mayTakeAny(run model.Run, keys ...uuid.UUID) bool {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	for _, key := range keys {
		digest := h.pool.Digest(key, run.ProjectID, run.Image)
		if digest != "" && digest == run.ImageDigest && h.runsUnderLocked(key, run) {
			return true
		}
	}
	return false
}

// pullImage are those of these agents that run under the run's policy and are pulling the run's
// image (B145), asked in one hold of the mutex as by mayTakeAny.
func (h *AgentHub) pullImage(run model.Run, keys ...uuid.UUID) []uuid.UUID {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	var pulling []uuid.UUID
	for _, key := range keys {
		if h.pool.Coming(key, run.Image) && h.runsUnderLocked(key, run) {
			pulling = append(pulling, key)
		}
	}
	return pulling
}

// runsUnderAny says whether one of these agents runs under the run's policy, whatever images it
// holds.
func (h *AgentHub) runsUnderAny(run model.Run, keys ...uuid.UUID) bool {
	h.mutex.Lock()
	defer h.mutex.Unlock()
	return slices.ContainsFunc(keys, func(key uuid.UUID) bool { return h.runsUnderLocked(key, run) })
}

// runsUnderLocked says whether the agent's runs execute under the policy of the run's build; the
// caller holds the mutex.
func (h *AgentHub) runsUnderLocked(key uuid.UUID, run model.Run) bool {
	policy := ""
	if link, found := h.current[key]; found {
		policy = link.policy
	}
	return run.ExecutionPolicy == "" || run.Shard.Policy(policy) == run.ExecutionPolicy
}

// ExecutorKey is what an agent would execute a run under, beside its tree and recipe (B74): the
// digest it reported for the run's image and its runs' execution policy.
type ExecutorKey struct {
	ImageDigest     string
	ExecutionPolicy string
}

// ExecutorKeys implements Executors: the distinct keys of the connected agents that reported a
// digest of the run's image (B74, B83, B91), a run queued now would execute under one of them.
// An agent that reported none, or whose runs have no policy, gives no key.
func (h *AgentHub) ExecutorKeys(_ context.Context, run model.Run) ([]ExecutorKey, error) {
	project, image := run.ProjectID, run.Image
	h.mutex.Lock()
	links := make(map[uuid.UUID]string, len(h.current))
	for key, link := range h.current {
		if link.projects.Takes(run.Project) { // B158: no other agent's green answers for one that may not run it
			links[key] = link.policy
		}
	}
	h.mutex.Unlock()
	keys := []ExecutorKey{}
	for agent, policy := range links {
		digest := h.pool.Digest(agent, project, image)
		if digest == "" || policy == "" {
			continue
		}
		if key := (ExecutorKey{ImageDigest: digest, ExecutionPolicy: policy}); !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}
	slices.SortFunc(keys, func(left, right ExecutorKey) int {
		return cmp.Or(cmp.Compare(left.ImageDigest, right.ImageDigest), cmp.Compare(left.ExecutionPolicy, right.ExecutionPolicy))
	})
	return keys, nil
}
