package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// ExecutionPolicy is everything of a run's execution that can change its verdict and is not the
// tree, the image or the recipe (B74): the sandbox's limits and fixed settings as the runtime gets
// them (B70), the bounds of the workspace and of the log (B71), and the caches (B70).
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
	encoded, err := json.Marshal(p)
	if err != nil {
		panic("model: an execution policy is always encodable: " + err.Error())
	}
	sum := sha256.Sum256(encoded)
	return "sha256:" + hex.EncodeToString(sum[:])
}
