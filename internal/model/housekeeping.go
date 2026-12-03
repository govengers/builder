package model

import (
	"time"

	"github.com/google/uuid"
	"github.com/govengers/jobs"
)

// RemovedKind is what housekeeping removed (B75), a closed set for its metrics.
type RemovedKind string

// The kinds of what housekeeping removes.
const (
	// RemovedLog is the directory of a run whose files were pruned: its log and outcome file.
	RemovedLog RemovedKind = "log"
	// RemovedWorkspace is a workspace an ended run left behind.
	RemovedWorkspace RemovedKind = "workspace"
	// RemovedRef is an accepted or pushed ref of a pruned run, and what git collected after it.
	RemovedRef RemovedKind = "ref"
	// RemovedOrphan is a directory under runs/ without a run, or a ref of no run.
	RemovedOrphan RemovedKind = "orphan"
	// RemovedCache is the cache directory of a project that no longer exists.
	RemovedCache RemovedKind = "cache"
)

// RemovedKinds are every kind, in the order the metrics list them.
func RemovedKinds() []RemovedKind {
	return []RemovedKind{RemovedLog, RemovedWorkspace, RemovedRef, RemovedOrphan, RemovedCache}
}

// DataKind is a part of the data directory whose size housekeeping measures.
type DataKind string

// The measured parts of the data directory: git/, runs/ and cache/.
const (
	DataGit   DataKind = "git"
	DataRuns  DataKind = "runs"
	DataCache DataKind = "cache"
)

// DataKinds are every measured part.
func DataKinds() []DataKind { return []DataKind{DataGit, DataRuns, DataCache} }

// PrunedRun is a run whose files housekeeping marked as taken (B75).
type PrunedRun struct {
	ID        uuid.UUID
	ProjectID uuid.UUID
}

// RunFiles is what the record says of a run whose directory or ref housekeeping found.
type RunFiles struct {
	ID            uuid.UUID
	ProjectID     uuid.UUID
	State         RunState
	FilesPrunedAt *time.Time
}

// ended says whether the run reached a state it never leaves.
func (f RunFiles) ended() bool {
	return f.State == RunStateFinished || f.State == RunStateCancelled
}

// DirectoryAction is what housekeeping does with a run's directory runs/<run id>/.
type DirectoryAction int

// The actions on a run's directory.
const (
	KeepDirectory DirectoryAction = iota
	RemoveDirectory
	RemoveWorkspaceOnly
)

// RunDirectory is what housekeeping found of one directory runs/<run id>/: the record's run of
// that id (nil without one), whether it holds a workspace, and whether the run is still in use
// on this server (it executes, or a container of it exists).
type RunDirectory struct {
	Record       *RunFiles
	HasWorkspace bool
	InUse        bool
}

// Decide answers what to do with the directory and as which kind it counts (B75): a directory
// without a run goes whole as an orphan, and so does one whose run's files are marked as taken
// (the rest of a pass that stopped in the middle); an ended run that left its workspace loses
// the workspace, unless something still uses it. Everything else stays, the directory of every
// waiting, queued or running run above all.
func (d RunDirectory) Decide() (DirectoryAction, RemovedKind) {
	switch {
	case d.Record == nil:
		return RemoveDirectory, RemovedOrphan
	case d.InUse || !d.Record.ended():
		return KeepDirectory, ""
	case d.Record.FilesPrunedAt != nil:
		return RemoveDirectory, RemovedLog
	case d.HasWorkspace:
		return RemoveWorkspaceOnly, RemovedWorkspace
	default:
		return KeepDirectory, ""
	}
}

// RefAction answers whether housekeeping deletes a ref of the run (refs/accepted/<run id> or
// refs/runs/<run id>) and as which kind (B75): the refs of a run whose files are marked as taken
// go, and so does a ref of a run the record does not know; base refs are never asked about.
func RefAction(record *RunFiles) (bool, RemovedKind) {
	switch {
	case record == nil:
		return true, RemovedOrphan
	case record.FilesPrunedAt != nil:
		return true, RemovedRef
	default:
		return false, ""
	}
}

// QueueHousekeeping is the job queue of the housekeeping passes: a queue of its own, so a long
// pass never delays livewire's maintenance.
const QueueHousekeeping = "housekeeping"

// HousekeepingPassKind is one housekeeping pass (B75). It carries nothing: a pass reads the
// record and the data directory as they are when it runs. A failed pass is tried again a few
// times; the next day's pass takes over after that.
var HousekeepingPassKind = jobs.NewKind[struct{}]("housekeeping.pass", &jobs.KindOptions{Queue: QueueHousekeeping, MaximumAttempts: 3})

// HousekeepingPassKey coalesces the requests of a pass while one waits to start.
const HousekeepingPassKey = "housekeeping.pass"
