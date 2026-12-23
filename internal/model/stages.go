package model

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Stages are the boundaries of a run the server passes and what it measured on the way (B8): a
// nil field is a boundary the run never reached or a size never measured. The state times of the
// run (requested, queued, started, finished) are the record's own; the stages between them come
// from the server's clock and are written with the transition that follows them (B5).
type Stages struct {
	PushBegan    *time.Time // the push of its snapshot was authenticated
	PushReceived *time.Time // receive-pack ended
	PackBytes    *int64     // the bytes of the push's request
	PackObjects  *int64     // the objects its pack held, as its header says
	SlotGranted  *time.Time // the scheduler gave it a slot (B71)
	// The execution's way from its slot to the command, one boundary per step (Boundaries).
	CheckoutBegan    *time.Time
	CheckoutEnded    *time.Time
	CheckoutFiles    *int64
	CheckoutBytes    *int64
	SandboxPrepared  *time.Time // an earlier attempt's sandbox removed (the caches follow the image)
	ImageReady       *time.Time // the image inspected, or pulled
	NetworkCreated   *time.Time // the run's network
	ContainerCreated *time.Time // the container, not started
	SandboxCreated   *time.Time // the runtime's event stream showed the container's creation (B63)
	CommandStarted   *time.Time // the container's start asked of the runtime
	CommandEnded     *time.Time // the runtime answered the container's end
	SandboxRemoved   *time.Time
	LogBytes         *int64
	// An agent's run (B99): the agent's receipt of its assign, the leader's receipt of its verdict,
	// and the stages the agent measured between them and sent in its `finished`.
	Delivered *time.Time
	Reported  *time.Time
	Agent     AgentStages
}

// With answers the stages with every field later sets taking its value; the others stay.
func (s Stages) With(later Stages) Stages {
	merged := s
	for _, field := range []struct{ into, from **time.Time }{
		{&merged.PushBegan, &later.PushBegan},
		{&merged.Delivered, &later.Delivered},
		{&merged.Reported, &later.Reported},
		{&merged.PushReceived, &later.PushReceived},
		{&merged.SlotGranted, &later.SlotGranted},
		{&merged.CheckoutBegan, &later.CheckoutBegan},
		{&merged.CheckoutEnded, &later.CheckoutEnded},
		{&merged.SandboxPrepared, &later.SandboxPrepared},
		{&merged.ImageReady, &later.ImageReady},
		{&merged.NetworkCreated, &later.NetworkCreated},
		{&merged.ContainerCreated, &later.ContainerCreated},
		{&merged.SandboxCreated, &later.SandboxCreated},
		{&merged.CommandStarted, &later.CommandStarted},
		{&merged.CommandEnded, &later.CommandEnded},
		{&merged.SandboxRemoved, &later.SandboxRemoved},
	} {
		if *field.from != nil {
			*field.into = *field.from
		}
	}
	for _, field := range []struct{ into, from **int64 }{
		{&merged.PackBytes, &later.PackBytes},
		{&merged.PackObjects, &later.PackObjects},
		{&merged.CheckoutFiles, &later.CheckoutFiles},
		{&merged.CheckoutBytes, &later.CheckoutBytes},
		{&merged.LogBytes, &later.LogBytes},
	} {
		if *field.from != nil {
			*field.into = *field.from
		}
	}
	if later.Agent != nil {
		merged.Agent = later.Agent
	}
	return merged
}

// Stage names one timed stretch of a run (B8), the stretch that ends at one boundary; the set is
// closed, so it labels metrics.
type Stage string

// The stages of a run, in the order a run passes them, each named by the step that ends it.
const (
	StageRequest   Stage = "request"   // the request to its push's start: the caller's snapshot and push setup
	StagePush      Stage = "push"      // the upload, to receive-pack's end
	StageIntake    Stage = "intake"    // to queued: the snapshot read and the run queued (from the request, for a run with ref)
	StageQueue     Stage = "queue"     // queued to a slot
	StageSlot      Stage = "slot"      // the slot to the checkout's start: the execution read its run and made its log
	StageCheckout  Stage = "checkout"  // the workspace's checkout
	StagePrepare   Stage = "prepare"   // the caches made and an earlier attempt's sandbox removed
	StageImage     Stage = "image"     // the image inspected, or pulled
	StageNetwork   Stage = "network"   // the run's network created
	StageContainer Stage = "container" // the container created
	StageEvents    Stage = "events"    // the event stream proved it sees the container (B63)
	StageStart     Stage = "start"     // the run recorded as running
	StageLaunch    Stage = "launch"    // to the container's start asked of the runtime
	StageCommand   Stage = "command"   // the recipe's command, start to the runtime's answer of its end
	StageRemove    Stage = "remove"    // the sandbox removed
	// An agent's run (B99) passes request, push, intake, queue (to its agent taken), these three,
	// and record; the agent's own stages between deliver and report come with W8e.
	StageAssign  Stage = "assign"  // to the assignment's commit
	StageDeliver Stage = "deliver" // to the agent's receipt of its assign
	// The agent's own stages between deliver and report, as it measured them (B99): image,
	// network, checkout, container and events are the ones inside claim, named as M1's.
	StageFetch    Stage = "fetch"    // the run's objects in the agent's store
	StageClaim    Stage = "claim"    // a ready sandbox taken, or a cold one prepared
	StageFixtures Stage = "fixtures" // a fixture key that differs (B93)
	StageApply    Stage = "apply"    // the run's tree applied (B92)
	StageHandoff  Stage = "handoff"  // to the runner's acknowledgement of exec
	StageCollect  Stage = "collect"  // to the outcome decided
	StageReport   Stage = "report"   // to the leader's receipt of its verdict
	StageRecord   Stage = "record"   // the verdict recorded
	// A build's own steps (B120), which only its assignment keeps: they are no stretch of its run.
	StageList    Stage = "list"    // the plan's packages listed, inside command
	StageCompile Stage = "compile" // every package compiled, inside command
	StageKeep    Stage = "keep"    // the outputs copied out and hashed
	StageUpload  Stage = "upload"  // the test binaries given to the server
	// StageTimeToVerdict spans them all: the request to the verdict.
	StageTimeToVerdict Stage = "verdict"
)

// AllStages are every stage, in the order a run passes them; StageTimeToVerdict, last, spans them
// all.
func AllStages() []Stage {
	return []Stage{
		StageRequest, StagePush, StageIntake, StageQueue, StageSlot, StageCheckout, StagePrepare, StageImage, StageNetwork,
		StageContainer, StageEvents, StageStart, StageLaunch, StageCommand, StageRemove, StageAssign, StageDeliver, StageFetch,
		StageClaim, StageFixtures, StageApply, StageHandoff, StageCollect, StageReport, StageRecord, StageTimeToVerdict,
	}
}

// StageDuration is how long a run spent in one stage.
type StageDuration struct {
	Stage    Stage
	Duration time.Duration
}

// agentStages are an agent's own stages between deliver and report, in B99's order; the stages
// inside claim (AgentInnerStages) are not among them.
var agentStages = []Stage{StageFetch, StageClaim, StageFixtures, StageApply, StageHandoff, StageCommand, StageCollect}

// buildStages are a build's own, in the order it passes them.
var buildStages = []Stage{StageList, StageCompile, StageKeep, StageUpload}

// agentInnerStages are the stages inside an agent's claim (B99).
var agentInnerStages = []Stage{StageImage, StageNetwork, StageCheckout, StageContainer, StageEvents}

// AgentStages are the stages an agent measured of its run and sent in its `finished`, by name (B99).
type AgentStages map[Stage]time.Duration

// agentStageCeiling is the longest stage an agent may report: a recipe's longest timeout (B61), and
// far below what overflows a duration in nanoseconds.
const agentStageCeiling = 24 * time.Hour

// ParseAgentStages reads a `finished`'s stages, milliseconds by name (B99): a stage it does not
// know is left out (a newer agent's); a negative or fractional one, or one over agentStageCeiling,
// is an error; none is nil.
func ParseAgentStages(raw []byte) (AgentStages, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var milliseconds map[string]int64
	if err := json.Unmarshal(raw, &milliseconds); err != nil {
		return nil, fmt.Errorf("an agent's stages: %w", err)
	}
	known := map[Stage]bool{}
	for _, stage := range slices.Concat(agentStages, agentInnerStages, buildStages) {
		known[stage] = true
	}
	stages := AgentStages{}
	for name, took := range milliseconds {
		if took < 0 || took > agentStageCeiling.Milliseconds() {
			return nil, fmt.Errorf("an agent's stage %s took %d ms, outside 0 to %d", name, took, agentStageCeiling.Milliseconds())
		}
		if known[Stage(name)] {
			stages[Stage(name)] = time.Duration(took) * time.Millisecond
		}
	}
	return stages, nil
}

// MarshalJSON writes the stages as milliseconds by name, as the agent sent them.
func (a AgentStages) MarshalJSON() ([]byte, error) {
	milliseconds := make(map[string]int64, len(a))
	for stage, took := range a {
		milliseconds[string(stage)] = took.Milliseconds()
	}
	return json.Marshal(milliseconds)
}

// BuildSummary names what a build's steps and the agent's stages around them took, "" without a
// build step.
func (a AgentStages) BuildSummary() string {
	if !slices.ContainsFunc(buildStages, func(stage Stage) bool { _, found := a[stage]; return found }) {
		return ""
	}
	var said []string
	for _, stage := range []Stage{StageFetch, StageClaim, StageCheckout, StageCommand, StageList, StageCompile, StageKeep, StageUpload} {
		if took, found := a[stage]; found {
			said = append(said, fmt.Sprintf("%s %s", stage, took.Round(100*time.Millisecond)))
		}
	}
	return strings.Join(said, ", ")
}

// UnmarshalJSON reads the stages as MarshalJSON writes them.
func (a *AgentStages) UnmarshalJSON(raw []byte) error {
	parsed, err := ParseAgentStages(raw)
	if err != nil {
		return err
	}
	*a = parsed
	return nil
}

// AgentInnerStages answers the stages inside an agent's claim the run reported (B99), in their
// order; they are part of claim, so StageDurations leaves them out. Each is capped at what is left
// of claim's duration as StageDurations clamps it, so together they never pass claim; without a
// claim in StageDurations there are none.
func (r Run) AgentInnerStages() []StageDuration {
	durations := r.StageDurations()
	index := slices.IndexFunc(durations, func(stage StageDuration) bool { return stage.Stage == StageClaim })
	if index < 0 {
		return nil
	}
	left := durations[index].Duration
	var inner []StageDuration
	for _, stage := range agentInnerStages {
		if took, found := r.Stages.Agent[stage]; found {
			took = min(took, left)
			left -= took
			inner = append(inner, StageDuration{Stage: stage, Duration: took})
		}
	}
	return inner
}

// StageDurations answers how long the run spent in each stage, in the order of AllStages: a stage
// runs from the latest boundary the run reached before it to its own, so a boundary the run
// skipped (a run with ref has no push) or that a runtime does not report adds its time to the
// next stage, and the stages always add up to the time to verdict. A stage whose own boundary the
// run did not reach is left out, and so is the time to verdict of a run without one. The ends
// come from two clocks, the record's and the server's, on one host in version 1 (B50); a stretch
// they disagree on by a few microseconds counts as zero, never negative.
func (r Run) StageDurations() []StageDuration {
	stages := r.Stages
	type stageBoundary struct {
		stage Stage
		at    *time.Time
	}
	boundaries := []stageBoundary{
		{StageRequest, stages.PushBegan},
		{StagePush, stages.PushReceived},
		{StageIntake, r.QueuedAt},
		{StageQueue, stages.SlotGranted},
		{StageSlot, stages.CheckoutBegan},
		{StageCheckout, stages.CheckoutEnded},
		{StagePrepare, stages.SandboxPrepared},
		{StageImage, stages.ImageReady},
		{StageNetwork, stages.NetworkCreated},
		{StageContainer, stages.ContainerCreated},
		{StageEvents, stages.SandboxCreated},
		{StageStart, r.StartedAt},
		{StageLaunch, stages.CommandStarted},
		{StageCommand, stages.CommandEnded},
		{StageRemove, stages.SandboxRemoved},
		{StageRecord, r.FinishedAt},
	}
	if r.AgentID != nil {
		boundaries = []stageBoundary{
			{StageRequest, stages.PushBegan},
			{StagePush, stages.PushReceived},
			{StageIntake, r.QueuedAt},
			{StageQueue, stages.SlotGranted},
			{StageAssign, r.StartedAt},
			{StageDeliver, stages.Delivered},
			{StageReport, stages.Reported},
			{StageRecord, r.FinishedAt},
		}
	}
	switch {
	case r.Split():
		// a split run passes no sandbox: what follows its queue is its parts' time (B138)
		boundaries = boundaries[:3]
	case r.IsPart():
		boundaries = boundaries[3:] // a part is queued as it is created (B136)
	}
	durations := make([]StageDuration, 0, len(boundaries)+len(agentStages)+1)
	previous := r.CreatedAt
	for _, boundary := range boundaries {
		if boundary.at == nil {
			continue
		}
		if boundary.stage == StageReport { // the agent's own stages come before it, from its clock
			for _, stage := range agentStages {
				if took, found := stages.Agent[stage]; found {
					took = min(took, max(boundary.at.Sub(previous), 0)) // never past the leader's own report
					durations = append(durations, StageDuration{Stage: stage, Duration: took})
					previous = previous.Add(took)
				}
			}
		}
		durations = append(durations, StageDuration{Stage: boundary.stage, Duration: max(boundary.at.Sub(previous), 0)})
		previous = later(previous, *boundary.at)
	}
	if r.FinishedAt != nil {
		durations = append(durations, StageDuration{Stage: StageTimeToVerdict, Duration: max(r.FinishedAt.Sub(r.CreatedAt), 0)})
	}
	return durations
}

func later(left, right time.Time) time.Time {
	if right.After(left) {
		return right
	}
	return left
}
