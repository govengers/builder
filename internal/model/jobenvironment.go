package model

import (
	"slices"
	"strings"

	"github.com/google/uuid"
)

// SandboxWorkspace is where every sandbox has the tree it judges, and the directory it is created
// in: the runtime makes a working directory that is missing, as root, and an image's own below the
// workspace would be left in it (B90).
const SandboxWorkspace = "/workspace"

// SandboxHome is every sandbox's home directory (B90).
const SandboxHome = "/home/builder"

// SandboxEnvironment is B90's fixed environment of every sandbox, the container's own: the home,
// the time zone, CI, and each cache's variable at its mount (SandboxCaches). The image's ENV comes
// beneath it, keyed by the image's digest.
func SandboxEnvironment() []string {
	environment := []string{"HOME=" + SandboxHome, "TZ=UTC", "CI=true"}
	for _, cache := range SandboxCaches {
		environment = append(environment, cache.Variable+"=/cache/"+cache.Name)
	}
	return environment
}

// The job frame's variables that name the execution itself (B87, B130): they differ per run and
// per attempt, so a unit's key leaves them out by name, as it does the fixtures' coordinates
// (B121).
const (
	RunIDVariable        = "BUILDER_RUN_ID"
	AssignmentIDVariable = "BUILDER_ASSIGNMENT_ID"
)

// UnitJobVariables are the variables a unit run's job frame carries (B87, B120, B130): the run's and
// the assignment's ids, and the run's Go environment with every target setting named.
func UnitJobVariables(run, assignment uuid.UUID, environment GoEnvironment) []string {
	return append([]string{RunIDVariable + "=" + run.String(), AssignmentIDVariable + "=" + assignment.String()}, environment.JobVariables()...)
}

// UnitJobEnvironment is the environment a unit's job runs with beyond its image's ENV, by name: B90's
// fixed environment, then the run's Go environment with every target setting named (JobVariables:
// an unset one is empty, as the job sees it), then frame, the frame's own other variables, later
// entries winning as the runner merges them (B87). The agent's job, a unit's payload and its key
// read one environment (B121); a key leaves RunIDVariable and AssignmentIDVariable out by name.
func UnitJobEnvironment(environment GoEnvironment, frame []string) map[string]string {
	merged := map[string]string{}
	for _, variable := range slices.Concat(SandboxEnvironment(), environment.JobVariables(), frame) {
		name, value, _ := strings.Cut(variable, "=")
		merged[name] = value
	}
	return merged
}
