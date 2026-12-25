package repository

import (
	"time"

	"github.com/govengers/builder/internal/model"
)

// SetUnlockTimeout bounds the fact maintenance's unlock for a test; it answers the bound before.
func SetUnlockTimeout(timeout time.Duration) time.Duration {
	before := unlockTimeout
	unlockTimeout = timeout
	return before
}

// SetRemovalStatementTime bounds what a statement of a removal of files may take.
func SetRemovalStatementTime(r *RunBlobRepository, bound string) { r.statementTime = bound }

// RunSQL is what the filterable reads of runs read from, for a test of their plans.
var RunSQL = runSQL

// FactMilliseconds are the stage columns a run's fact gets, by their stage, and its time to verdict.
func FactMilliseconds(run model.Run) (map[string]*int64, int64) {
	fact := toFact(run)
	return map[string]*int64{
		"request": fact.RequestMilliseconds, "push": fact.PushMilliseconds, "intake": fact.IntakeMilliseconds, "queue": fact.QueueMilliseconds,
		"slot": fact.SlotMilliseconds, "checkout": fact.CheckoutMilliseconds, "prepare": fact.PrepareMilliseconds, "image": fact.ImageMilliseconds,
		"network": fact.NetworkMilliseconds, "container": fact.ContainerMilliseconds, "events": fact.EventsMilliseconds, "start": fact.StartMilliseconds,
		"launch": fact.LaunchMilliseconds, "command": fact.CommandMilliseconds, "remove": fact.RemoveMilliseconds, "record": fact.RecordMilliseconds,
		"assign": fact.AssignMilliseconds, "deliver": fact.DeliverMilliseconds, "report": fact.ReportMilliseconds,
	}, fact.VerdictMilliseconds
}

// SetMirroredPage sets how many projects one read of the mirrored ones answers.
func (r *ProjectRepository) SetMirroredPage(size int32) {
	r.mirroredPage = size
}

// SetKeyIDBound sets how many key IDs in use the start check reads at most.
func (r *ProjectRepository) SetKeyIDBound(bound int32) {
	r.keyIDBound = bound
}

// SetAbsentPage makes Absent read pages of size agents.
func SetAbsentPage(r *AgentRepository, size int32) { r.absentPage = size }
