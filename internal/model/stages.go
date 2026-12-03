package model

import (
	"time"
)

// Stages are the boundaries of a run the server passes and what it measured on the way (B8): a
// nil field is a boundary the run never reached or a size never measured. The state times of the
// run (requested, queued, started, finished) are the record's own; the stages between them come
// from the server's clock and are written with the transition that follows them (B5).
type Stages struct {
	PushBegan      *time.Time // the push of its snapshot was authenticated
	PushReceived   *time.Time // receive-pack ended
	PackBytes      *int64     // the bytes of the push's request
	PackObjects    *int64     // the objects its pack held, as its header says
	SlotGranted    *time.Time // the scheduler gave it a slot (B71)
	CheckoutBegan  *time.Time
	CheckoutEnded  *time.Time
	CheckoutFiles  *int64
	CheckoutBytes  *int64
	SandboxCreated *time.Time
	CommandStarted *time.Time
	CommandEnded   *time.Time
	SandboxRemoved *time.Time
	LogBytes       *int64
}

// With answers the stages with every field later sets taking its value; the others stay.
func (s Stages) With(later Stages) Stages {
	merged := s
	for _, field := range []struct{ into, from **time.Time }{
		{&merged.PushBegan, &later.PushBegan},
		{&merged.PushReceived, &later.PushReceived},
		{&merged.SlotGranted, &later.SlotGranted},
		{&merged.CheckoutBegan, &later.CheckoutBegan},
		{&merged.CheckoutEnded, &later.CheckoutEnded},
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
	return merged
}

// Stage names one timed stretch of a run (B8); the set is closed, so it labels metrics.
type Stage string

// The stages of a run, in the order a run passes them.
const (
	StagePush          Stage = "push"           // the upload: push began to receive-pack ended
	StageIntake        Stage = "intake"         // receive-pack ended to queued
	StageQueue         Stage = "queue"          // queued to a slot
	StageCheckout      Stage = "checkout"       // the workspace's checkout
	StageCreate        Stage = "sandbox_create" // checkout ended to the sandbox created
	StageLaunch        Stage = "launch"         // the sandbox created to the command started
	StageCommand       Stage = "command"        // the recipe's command
	StageRemove        Stage = "sandbox_remove" // the command ended to the sandbox removed
	StageRecord        Stage = "record"         // the sandbox removed to the verdict recorded
	StageTimeToVerdict Stage = "verdict"        // the request to the verdict, the whole of it
)

// AllStages are every stage, in the order a run passes them; StageTimeToVerdict spans them all.
func AllStages() []Stage {
	return []Stage{StagePush, StageIntake, StageQueue, StageCheckout, StageCreate, StageLaunch, StageCommand, StageRemove, StageRecord, StageTimeToVerdict}
}

// StageDuration is how long a run spent in one stage.
type StageDuration struct {
	Stage    Stage
	Duration time.Duration
}

// StageDurations answers how long the run spent in each stage whose both ends it reached, in the
// order of AllStages. The ends come from two clocks, the record's and the server's, on one host
// in version 1 (B50); a stretch they disagree on by a few microseconds counts as zero, never
// negative.
func (r Run) StageDurations() []StageDuration {
	stages := r.Stages
	spans := []struct {
		stage      Stage
		from, till *time.Time
	}{
		{StagePush, stages.PushBegan, stages.PushReceived},
		{StageIntake, stages.PushReceived, r.QueuedAt},
		{StageQueue, r.QueuedAt, stages.SlotGranted},
		{StageCheckout, stages.CheckoutBegan, stages.CheckoutEnded},
		{StageCreate, stages.CheckoutEnded, stages.SandboxCreated},
		{StageLaunch, stages.SandboxCreated, stages.CommandStarted},
		{StageCommand, stages.CommandStarted, stages.CommandEnded},
		{StageRemove, stages.CommandEnded, stages.SandboxRemoved},
		{StageRecord, stages.SandboxRemoved, r.FinishedAt},
		{StageTimeToVerdict, &r.CreatedAt, r.FinishedAt},
	}
	durations := make([]StageDuration, 0, len(spans))
	for _, span := range spans {
		if span.from == nil || span.till == nil {
			continue
		}
		durations = append(durations, StageDuration{Stage: span.stage, Duration: max(span.till.Sub(*span.from), 0)})
	}
	return durations
}

// Checkout is a workspace checked out: the commit's tree and the files and bytes written (B71).
type Checkout struct {
	Tree  string
	Files int64
	Bytes int64
}
