package model

// Unprepared is a sandbox's preparation that failed on an agent, so the command never started: the
// step it failed at, and whether it ran out of time there.
type Unprepared struct {
	Stage   PreparationStage `json:"stage"`
	Timeout bool             `json:"timeout,omitempty"`
}

// PreparationStage is a step of a sandbox's preparation.
type PreparationStage string

// The steps a preparation fails at: the fetch of the run's objects and inputs onto the host, the image's lookup, the sandbox's directories and its runner's
// socket, the project's caches on the host, the network, the checkout, a workspace that does not
// match its tree, placing the inputs, an input that is not the file its hash names, and the
// container's creation and start.
const (
	PreparationFetch        PreparationStage = "fetch"
	PreparationImage        PreparationStage = "image"
	PreparationDirectory    PreparationStage = "directory"
	PreparationCache        PreparationStage = "cache"
	PreparationNetwork      PreparationStage = "network"
	PreparationCheckout     PreparationStage = "checkout"
	PreparationMismatch     PreparationStage = "mismatch"
	PreparationInputs       PreparationStage = "inputs"
	PreparationChangedInput PreparationStage = "changed_input"
	PreparationContainer    PreparationStage = "container"
)

// String is the failure as an agent's reason names it.
func (u Unprepared) String() string {
	if u.Timeout {
		return string(u.Stage) + " timed out"
	}
	return string(u.Stage) + " failed"
}

// HostsFault says whether the failure can be the host's alone to answer for: not one that lies in
// the project's files or in its directory on the host.
func (u Unprepared) HostsFault() bool {
	return u.Stage != PreparationCache && u.Stage != PreparationMismatch && u.Stage != PreparationChangedInput
}
