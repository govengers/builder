package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// ExecutionPolicyVersion is the version of how the server checks out and executes a run beyond
// what ExecutionPolicy's values say: raise it by hand with every change of that (the workspace's
// commit or checkout, the attributes' handling, what a sandbox gets that is not a value here), so
// the greens from before no longer answer (B74). 1: the workspace of a pushed snapshot at P(T).
const ExecutionPolicyVersion = 1

// ExecutionPolicy is everything of a run's execution that can change its verdict and is not the
// tree, the image or the recipe (B74): the sandbox's limits and fixed settings as the runtime gets
// them (B70), the bounds of the workspace and of the log (B71), and the caches (B70); its
// fingerprint includes ExecutionPolicyVersion.
type ExecutionPolicy struct {
	Sandbox        []string `json:"sandbox"`
	WorkspaceBytes int64    `json:"workspaceBytes"`
	WorkspaceFiles int64    `json:"workspaceFiles"`
	LogHead        int      `json:"logHead"`
	LogTail        int      `json:"logTail"`
	Caches         []Cache  `json:"caches"`
}

// Fingerprint is the policy's hash, "sha256:<hex>": equal policies have equal fingerprints, and
// any change of one of its values changes it.
func (p ExecutionPolicy) Fingerprint() string {
	encoded, err := json.Marshal(struct {
		Version int `json:"version"`
		ExecutionPolicy
	}{Version: ExecutionPolicyVersion, ExecutionPolicy: p})
	if err != nil {
		panic("model: an execution policy is always encodable: " + err.Error())
	}
	sum := sha256.Sum256(encoded)
	return "sha256:" + hex.EncodeToString(sum[:])
}
