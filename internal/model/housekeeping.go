package model

import (
	"context"
	"errors"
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
	// RemovedRef is an accepted, pushed or pin ref of a pruned run, or a retired base ref.
	RemovedRef RemovedKind = "ref"
	// RemovedOrphan is a directory under runs/ without a run, or a ref of no run.
	RemovedOrphan RemovedKind = "orphan"
	// RemovedCache is the cache directory of a project that no longer exists.
	RemovedCache RemovedKind = "cache"
	// RemovedCacheEntry is an entry of a living project's image cache, evicted over the bound (B70).
	RemovedCacheEntry RemovedKind = "cache_entry"
	// RemovedBlob is a file between agents no run names any more (B144).
	RemovedBlob RemovedKind = "blob"
)

// RemovedKinds are every kind, in the order the metrics list them.
func RemovedKinds() []RemovedKind {
	return []RemovedKind{RemovedLog, RemovedWorkspace, RemovedRef, RemovedOrphan, RemovedCache, RemovedCacheEntry, RemovedBlob}
}

// DataKind is a part of the data directory whose size housekeeping measures.
type DataKind string

// The measured parts of the data directory: git/, runs/, cache/ and blobs/.
const (
	DataGit   DataKind = "git"
	DataRuns  DataKind = "runs"
	DataCache DataKind = "cache"
	DataBlobs DataKind = "blobs"
)

// DataKinds are every measured part.
func DataKinds() []DataKind { return []DataKind{DataGit, DataRuns, DataCache, DataBlobs} }

// PrunedRun is a run whose files housekeeping marked as taken (B75), and when.
type PrunedRun struct {
	ID       uuid.UUID
	PrunedAt time.Time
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
// that id (nil without one), whether it holds a workspace, and whether the run may still be in use
// on this server (it executes, a container of it exists, or the runtime could not be asked).
type RunDirectory struct {
	Record       *RunFiles
	HasWorkspace bool
	InUse        bool
}

// Decide answers what to do with the directory and as which kind it counts (B75). Whatever may
// still be in use stays, a directory without a run included: a container may mount it. Otherwise
// a directory without a run goes whole as an orphan, and so does one whose run's files are marked
// as taken (the rest of a pass that stopped in the middle); an ended run that left its workspace
// loses the workspace. Everything else stays, the directory of every waiting, queued or running
// run above all.
func (d RunDirectory) Decide() (DirectoryAction, RemovedKind) {
	switch {
	case d.InUse:
		return KeepDirectory, ""
	case d.Record == nil:
		return RemoveDirectory, RemovedOrphan
	case !d.Record.ended():
		return KeepDirectory, ""
	case d.Record.FilesPrunedAt != nil:
		return RemoveDirectory, RemovedLog
	case d.HasWorkspace:
		return RemoveWorkspaceOnly, RemovedWorkspace
	default:
		return KeepDirectory, ""
	}
}

// OrphanRefAge is how old a run id must be before a ref of it without a run goes: the pin of
// a run with ref is written before the run's row commits (B69, B75).
const OrphanRefAge = time.Hour

// RefAction answers whether housekeeping deletes the refs of run (refs/accepted/<run id>,
// refs/runs/<run id>, refs/pins/<run id>) and as which kind (B75): the refs of a run whose files
// are marked as taken go, and so do those of a run the record does not know once its id, a
// UUIDv7, is older than OrphanRefAge at now. Base refs are never asked about.
func RefAction(run uuid.UUID, record *RunFiles, now time.Time) (bool, RemovedKind) {
	switch {
	case record == nil:
		seconds, nanoseconds := run.Time().UnixTime()
		return now.Sub(time.Unix(seconds, nanoseconds)) > OrphanRefAge, RemovedOrphan
	case record.FilesPrunedAt != nil:
		return true, RemovedRef
	default:
		return false, ""
	}
}

// QueueHousekeeping is the job queue of the housekeeping passes: a queue of its own, so a long
// pass never delays livewire's maintenance.
const QueueHousekeeping = "housekeeping"

// HousekeepingPass is one housekeeping pass (B75): Daily for the pass at HOUSEKEEPING_AT, the only
// one after which a collection's window longer than 10 minutes runs (B117). Otherwise a pass reads
// the record and the data directory as they are when it runs.
type HousekeepingPass struct {
	Daily bool `json:"daily,omitempty"`
}

// HousekeepingPassKind is one housekeeping pass (B75). A failed pass is tried again a few times;
// the next day's pass takes over after that.
var HousekeepingPassKind = jobs.NewKind[HousekeepingPass]("housekeeping.pass", &jobs.KindOptions{Queue: QueueHousekeeping, MaximumAttempts: 3})

// HousekeepingPassKey coalesces the requests of a pass while one waits to start;
// HousekeepingDailyPassKey the daily one's, apart, so a waiting pass that is not the daily one
// never absorbs it and its long and eventual windows (B117).
const (
	HousekeepingPassKey      = "housekeeping.pass"
	HousekeepingDailyPassKey = "housekeeping.pass.daily"
)

// BlobTotalKind drops ended unit runs' binaries and keeps the files between agents under their
// total between the passes (B144): every BlobTotalInterval, on the housekeeping queue; a failed
// one is left to the next.
var BlobTotalKind = jobs.NewKind[struct{}]("housekeeping.blob_total", &jobs.KindOptions{Queue: QueueHousekeeping, MaximumAttempts: 1})

// BlobTotalInterval is how often the files' total is kept: the agents write some gigabytes an
// hour, so the total is passed by little.
const BlobTotalInterval = 10 * time.Minute

// CacheBoundKind bounds every project's image caches between the passes (B70): every
// CacheBoundInterval, on the housekeeping queue; a failed one is left to the next.
var CacheBoundKind = jobs.NewKind[struct{}]("housekeeping.cache_bound", &jobs.KindOptions{Queue: QueueHousekeeping, MaximumAttempts: 1})

// CacheBoundInterval is how often the image caches are bounded: a busy project grows by a few
// gigabytes an hour at most, so its caches stay within a few gigabytes of their bound.
const CacheBoundInterval = 15 * time.Minute

// PushedPackSweepKind removes the kept bodies of pushes nothing replays any more (B167), every
// PushedPackSweepInterval on the housekeeping queue; a failed one is left to the next.
var PushedPackSweepKind = jobs.NewKind[struct{}]("housekeeping.pushed_packs", &jobs.KindOptions{Queue: QueueHousekeeping, MaximumAttempts: 1})

// PushedPackSweepInterval is how often the kept pushes are swept: they are bulky, and go at an
// age of hours.
const PushedPackSweepInterval = 10 * time.Minute

// ConsolidationPayload names the project whose repository's packs a consolidation merges.
type ConsolidationPayload struct {
	ProjectID uuid.UUID `json:"projectId"`
}

// ConsolidationKind merges the packs of one project's repository without pruning anything (B75),
// requested by an accept that finds too many.
var ConsolidationKind = jobs.NewKind[ConsolidationPayload]("housekeeping.consolidate", &jobs.KindOptions{Queue: QueueHousekeeping, MaximumAttempts: 3})

// ConsolidationKey coalesces the requests of one repository's consolidation while one waits.
func ConsolidationKey(project uuid.UUID) string {
	return "housekeeping.consolidate:" + project.String()
}

// CollectionPayload names the project whose repository a collection's window of its own collects
// (B117): one that never fits a pass, or Eventual, after 3 passes in a row in which it was busy.
type CollectionPayload struct {
	ProjectID uuid.UUID `json:"projectId"`
	Eventual  bool      `json:"eventual,omitempty"`
}

// CollectionKind is a collection's window in a job of its own, which a pass requests and which
// runs after it (B117). It is not tried again: the next pass decides anew.
var CollectionKind = jobs.NewKind[CollectionPayload]("housekeeping.collect", &jobs.KindOptions{Queue: QueueHousekeeping, MaximumAttempts: 1})

// CollectionKey coalesces the requests of one repository's collection while one waits.
func CollectionKey(project uuid.UUID) string {
	return "housekeeping.collect:" + project.String()
}

// CollectionResult is how a repository's collection ended (B117), a closed set for its metrics.
type CollectionResult string

const (
	// CollectionCollected: the window ran to its end.
	CollectionCollected CollectionResult = "collected"
	// CollectionBusy: B75's consolidation lock, or the holds in flight past the drain, or a lock
	// of another process.
	CollectionBusy CollectionResult = "busy"
	// CollectionNoRoom: too little free space or memory for the window, nothing written.
	CollectionNoRoom CollectionResult = "no_room"
	// CollectionDangling: a ref names a missing object; nothing done.
	CollectionDangling CollectionResult = "dangling"
	// CollectionTimedOut: the window ran into its bound and was killed and drained.
	CollectionTimedOut CollectionResult = "timed_out"
	// CollectionFailed: anything else, a repository that borrows objects among it.
	CollectionFailed CollectionResult = "failed"
	// CollectionNotReached: the pass had no time left for the repository's window, or the
	// window, measured under its exclusive lock, no longer fit (ErrNoTime): nothing written.
	CollectionNotReached CollectionResult = "not_reached"
)

// CollectionResults are every result, in the order the metrics list them.
func CollectionResults() []CollectionResult {
	return []CollectionResult{
		CollectionCollected, CollectionBusy, CollectionNoRoom, CollectionDangling, CollectionTimedOut, CollectionFailed, CollectionNotReached,
	}
}

// Failing says whether a repository whose last attempt ended so needs an operator's look (B117's
// alert): not one the pass merely did not reach, nor the zero result of no attempt.
func (r CollectionResult) Failing() bool {
	return r != "" && r != CollectionCollected && r != CollectionNotReached
}

// ErrNoRoom is a collection's window the data volume's space or the memory cannot hold (B117).
var ErrNoRoom = errors.New("too little room for a collection's window")

// ErrNoTime is a collection's window that, measured under its exclusive lock, no longer fits the
// time left to it or runs longer than its pass may start (B117): it gives the repository back.
var ErrNoTime = errors.New("the collection's window no longer fits")

// CollectOptions configure one window (B117): Drain bounds the wait for the holds in flight, Bound
// answers the window's own bound from the repository's pack bytes, and Admit, under the exclusive
// lock with the final measure, checks that the window still fits (ErrNoTime) and reserves the
// room it needs for the measured pack bytes and objects (ErrNoRoom), answering a release of its
// reservation.
type CollectOptions struct {
	// MayMoveEnd lets a window of its own (a job) move the end it promised later once, after its
	// drain, from the measure under the exclusive lock, instead of giving the repository back.
	MayMoveEnd bool
	Drain      time.Duration
	Bound      func(packBytes int64) time.Duration
	Admit      func(ctx context.Context, packBytes, objects int64) (func(), error)
}

// Collection is how one window went (B117).
type Collection struct {
	Result CollectionResult
	// Reason is why a window did not collect, nil for one that did.
	Reason        error
	Before, After ObjectCounts
	// AfterError is why After is unknown: the measure after the window failed, ran into its bound
	// or was skipped once the window's context ended; nil when After was measured.
	AfterError    error
	Drain, Window time.Duration
}

// ObjectCounts are a repository's objects as `git count-objects -v` reads them.
type ObjectCounts struct {
	PackBytes int64
	Packs     int64
	Objects   int64
}
