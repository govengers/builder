package model

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// ExecutionPolicyVersion is the version of how the server checks out and executes a run beyond
// what ExecutionPolicy's values say: raise it by hand with every change of that (the workspace's
// commit or checkout, the attributes' handling, what a sandbox gets that is not a value here), so
// the greens from before no longer answer (B74). 1: the workspace of a pushed snapshot at P(T).
const ExecutionPolicyVersion = 1

// ExecutionPolicy is everything of a run's execution that can change its verdict and is not the
// tree, the image or the recipe (B74): the sandbox's limits and fixed settings as the runtime gets
// them (B70), the bounds of the workspace and of the log (B71), and the caches (B70); for a run
// with units, its Go environment (B120, B130), nil for a command recipe's run, whose fingerprint
// stays what it was before units. Its fingerprint includes ExecutionPolicyVersion.
type ExecutionPolicy struct {
	Sandbox        []string       `json:"sandbox"`
	WorkspaceBytes int64          `json:"workspaceBytes"`
	WorkspaceFiles int64          `json:"workspaceFiles"`
	LogHead        int            `json:"logHead"`
	LogTail        int            `json:"logTail"`
	Caches         []Cache        `json:"caches"`
	Go             *GoEnvironment `json:"go,omitempty"`
}

// FrozenGoSettings are B120's fixed settings of a unit run's listing, compiles and units, the same
// for every run: no user go env file, no other toolchain, no flags, no workspace file, the
// toolchain's own experiments.
func FrozenGoSettings() []string {
	return []string{"GOENV=off", "GOTOOLCHAIN=local", "GOFLAGS=", "GOWORK=off", "GOEXPERIMENT="}
}

// GoEnvironment is what a unit run's Go environment holds beyond FrozenGoSettings (B120, B130): the
// run's architecture and its level as the agent's hello reports them (GoAMD64 for amd64, GoARM64
// for arm64), and the server's UNIT_CGO_ENABLED, empty while unset (the toolchain then decides per
// image, which the image digest keys).
type GoEnvironment struct {
	GoArch     string
	GoAMD64    string
	GoARM64    string
	CGOEnabled string
}

// Variables answers the whole Go environment as variables: the frozen settings, then GOARCH, the
// level and CGO_ENABLED, each only when set. The fingerprint holds exactly these.
func (e GoEnvironment) Variables() []string {
	variables := FrozenGoSettings()
	for _, setting := range [][2]string{{"GOARCH", e.GoArch}, {"GOAMD64", e.GoAMD64}, {"GOARM64", e.GoARM64}, {"CGO_ENABLED", e.CGOEnabled}} {
		if setting[1] != "" {
			variables = append(variables, setting[0]+"="+setting[1])
		}
	}
	return variables
}

// targetSettings are the Go settings of a build's target that a unit run's job frame always names,
// set or empty (JobVariables).
var targetSettings = []string{"GOOS", "GOARCH", "GOAMD64", "GOARM64", "CGO_ENABLED"}

// JobVariables are Variables plus each target setting Variables leaves out, set empty: a job frame's
// variables replace the image's (B87), and Go reads an empty one as unset, so an image's own GOOS,
// GOARCH, level or CGO_ENABLED never reaches a unit run, which runs with exactly what was keyed
// (B120, B130).
func (e GoEnvironment) JobVariables() []string {
	variables := e.Variables()
	for _, name := range targetSettings {
		if !slices.ContainsFunc(variables, func(variable string) bool { return strings.HasPrefix(variable, name+"=") }) {
			variables = append(variables, name+"=")
		}
	}
	return variables
}

// MarshalJSON encodes the environment as its variables, so a change of the frozen settings changes
// every unit run's fingerprint.
func (e GoEnvironment) MarshalJSON() ([]byte, error) {
	return json.Marshal(e.Variables())
}

// UnmarshalJSON reads an environment as MarshalJSON writes it and nothing else: the frozen
// settings in their order, then GOARCH, the level and CGO_ENABLED, each at most once, in that
// order and with a value, each a value Go means (check): a known GOARCH, a level of its own
// architecture, CGO_ENABLED 0 or 1. An agent runs a unit run's build and units with
// exactly what the leader keyed (B120, B130).
func (e *GoEnvironment) UnmarshalJSON(data []byte) error {
	var variables []string
	if err := json.Unmarshal(data, &variables); err != nil {
		return fmt.Errorf("a Go environment is a list of variables: %w", err)
	}
	frozen := FrozenGoSettings()
	if len(variables) < len(frozen) || !slices.Equal(variables[:len(frozen)], frozen) {
		return fmt.Errorf("a Go environment starts with the frozen settings %q", frozen)
	}
	var read GoEnvironment
	fields := map[string]*string{"GOARCH": &read.GoArch, "GOAMD64": &read.GoAMD64, "GOARM64": &read.GoARM64, "CGO_ENABLED": &read.CGOEnabled}
	for _, variable := range variables[len(frozen):] {
		name, value, _ := strings.Cut(variable, "=")
		field, known := fields[name]
		if !known || value == "" || *field != "" {
			return fmt.Errorf("a Go environment's %q is not GOARCH, GOAMD64, GOARM64 or CGO_ENABLED with a value, once", variable)
		}
		*field = value
	}
	if err := read.check(); err != nil {
		return err
	}
	if !slices.Equal(read.Variables(), variables) {
		return fmt.Errorf("a Go environment's variables are in the order %q", read.Variables())
	}
	*e = read
	return nil
}

// GoArchitectures are the architectures Go builds for (go tool dist list's), the values a unit
// run's GOARCH may take.
var GoArchitectures = []string{"386", "amd64", "arm", "arm64", "loong64", "mips", "mips64", "mips64le", "mipsle", "ppc64", "ppc64le", "riscv64", "s390x", "wasm"}

// The levels Go reads (B130): GOAMD64 v1 to v4; GOARM64 v8.0 to v9.5 with lse and crypto.
var (
	GoAMD64Level = regexp.MustCompile(`^v[1-4]$`)
	GoARM64Level = regexp.MustCompile(`^v(8\.[0-9]|9\.[0-5])(,(lse|crypto))*$`)
)

// check refuses values no unit run's Go environment means: a GOARCH Go does not know, a level of
// another architecture's or of none, a CGO_ENABLED other than 0 or 1.
func (e GoEnvironment) check() error {
	switch {
	case e.GoArch == "" && (e.GoAMD64 != "" || e.GoARM64 != ""):
		return errors.New("a Go environment's level needs its GOARCH")
	case e.GoArch != "" && !slices.Contains(GoArchitectures, e.GoArch):
		return fmt.Errorf("a Go environment's GOARCH %q is none Go knows", e.GoArch)
	case e.GoAMD64 != "" && (e.GoArch != "amd64" || !GoAMD64Level.MatchString(e.GoAMD64)):
		return fmt.Errorf("a Go environment's GOAMD64 %q is v1 to v4 of amd64", e.GoAMD64)
	case e.GoARM64 != "" && (e.GoArch != "arm64" || !GoARM64Level.MatchString(e.GoARM64)):
		return fmt.Errorf("a Go environment's GOARM64 %q is v8.0 to v9.5 of arm64", e.GoARM64)
	case e.CGOEnabled != "" && e.CGOEnabled != "0" && e.CGOEnabled != "1":
		return fmt.Errorf("a Go environment's CGO_ENABLED %q is 0 or 1", e.CGOEnabled)
	}
	return nil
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
