package model

import (
	"cmp"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// RunState is where a run is: waiting for its push, queued for a sandbox, running, finished
// with a verdict, or cancelled.
type RunState string

// The states of a run.
const (
	RunStateWaiting   RunState = "waiting"
	RunStateQueued    RunState = "queued"
	RunStateRunning   RunState = "running"
	RunStateFinished  RunState = "finished"
	RunStateCancelled RunState = "cancelled"
)

// RunStates are every state, in the order the generated clients list them.
func RunStates() []RunState {
	return []RunState{RunStateWaiting, RunStateQueued, RunStateRunning, RunStateFinished, RunStateCancelled}
}

// runTransitions are the legal moves of a run, the one place that decides them. A finished or
// cancelled run moves no more.
// A queued run finishes without running only as errored (Finished): its image or commit was
// missing, its container did not start (B63, B69). So does a waiting run its intake refused
// before it had a tree to queue: a commit the repository lacks, a count that ran out of time
// (B69, B92).
var runTransitions = map[RunState][]RunState{
	RunStateWaiting: {RunStateQueued, RunStateFinished, RunStateCancelled},
	RunStateQueued:  {RunStateRunning, RunStateFinished, RunStateCancelled},
	// back to the queue only when its agent could not prepare its sandbox (MoveOff)
	RunStateRunning: {RunStateQueued, RunStateFinished, RunStateCancelled},
}

// CanBecome says whether a run in this state may move to next.
func (s RunState) CanBecome(next RunState) bool {
	return slices.Contains(runTransitions[s], next)
}

// Ended says whether a run in this state ended: finished or cancelled.
func (s RunState) Ended() bool { return s == RunStateFinished || s == RunStateCancelled }

// Verdict is the answer of a finished run (B14): `red` is a statement about the tree, `errored`
// one about the infrastructure, never a red.
type Verdict string

// The verdicts of a finished run.
const (
	VerdictGreen   Verdict = "green"
	VerdictRed     Verdict = "red"
	VerdictErrored Verdict = "errored"
)

// Verdicts are every verdict, in the order the generated clients list them.
func Verdicts() []Verdict { return []Verdict{VerdictGreen, VerdictRed, VerdictErrored} }

// maximumSummaryLength bounds a run's summary line, in bytes, as the database does.
const maximumSummaryLength = 500

var (
	// objectIDPattern is a git object id, SHA-1 or SHA-256, as git prints it.
	objectIDPattern = regexp.MustCompile(`^[0-9a-f]{40}([0-9a-f]{24})?$`)
	// imageDigestPattern is a content digest of an image, as the runtime reports it.
	imageDigestPattern = regexp.MustCompile(`^[a-z0-9]+:[0-9a-f]{32,128}$`)
)

// Run is one request to judge a tree with a project's recipe. Recipe and Image are copies taken
// when it was requested (B61); ImageDigest is what the executor started (an agent's run: its
// manifest's digest from its assignment on, B83). The times say when it
// entered each state, CreatedAt when it was requested; Verdict is empty unless it finished.
type Run struct {
	ID          uuid.UUID
	ProjectID   uuid.UUID
	Project     string
	Recipe      Recipe
	Image       string
	ImageDigest string
	State       RunState
	Verdict     Verdict
	Commit      string
	Tree        string
	ExitCode    *int
	// TimedOut is a red run its recipe's timeout ended (B132).
	TimedOut bool
	Summary  string
	// FirstFailure is a units run's first red unit (B124), nil while it has none.
	FirstFailure *FirstFailure
	RequestedBy  uuid.UUID
	// RequestedByName is the name of the key that requested the run; a key's name never changes.
	RequestedByName string
	CancelledBy     *uuid.UUID
	CreatedAt       time.Time
	QueuedAt        *time.Time
	// SplitQueuedAt is when a part's split run was queued, zero for a run that is no part. Only
	// the reads that queue a run fill it (ByID, ByIDAt, InStates).
	SplitQueuedAt time.Time
	// SplitRedAt is when the first part of a part's split run ended red, zero while none did; the
	// same reads fill it. It is on this process's monotonic clock: the age the database's clock
	// gives (B99), counted back from before the read.
	SplitRedAt  time.Time
	StartedAt   *time.Time
	FinishedAt  *time.Time
	CancelledAt *time.Time
	// Stages are the boundaries the run passed between its states (B8); ServerVersion is the
	// version of the server that executed it or recorded its end.
	Stages Stages
	// Load is the load on its command as its agent reported it (B133), nil while unknown.
	Load          *Load
	ServerVersion string
	// TreeTotals are the totals of the run's tree, counted once at intake (B92); nil for a run
	// that waits for its push, a run with a ref whose commit the repository lacks at its request,
	// and every run from before W8c.
	TreeTotals *TreeTotals
	// Fresh is a run its requester asked to execute whatever the record holds (B74).
	Fresh bool
	// First is a run its requester asked to go first within its project (B174); a part has its
	// split run's.
	First bool
	// Last is a run that goes behind all other waiting work, also work requested later (B174); a
	// part has its split run's.
	Last bool
	// Line is where its requester works (B127), empty for none.
	Line string
	// AnsweredFrom is the executed run whose verdict answered this one, SavedSeconds that run's
	// execution time (B74); both nil for a run that executed.
	AnsweredFrom *uuid.UUID
	SavedSeconds *int
	// Pushed is a run whose snapshot is pushed (B10), not one requested with a ref: it has a push
	// token, and a run with ref waits for its intake only (B92).
	Pushed bool
	// WorkspaceCommit is the commit the run's workspace was checked out at, P(T) of a pushed
	// snapshot (B67); ExecutionPolicy the fingerprint of the limits and fixed settings it executed
	// under (ExecutionPolicy). Both are set when it starts, and are part of the key (B74).
	WorkspaceCommit string
	ExecutionPolicy string
	// FilesPrunedAt is when housekeeping took the run's log and its accepted ref (B75); nil while
	// they are kept.
	FilesPrunedAt *time.Time
	// MaintenanceUntil is the end of the object collection's window that refused a push of the
	// run while it waited, its waiting deadline moved past it (B66, B117); nil for a run no window
	// refused.
	MaintenanceUntil *time.Time
	// AgentID is the key of the agent the run is assigned to, nil for a run no agent took (B83):
	// every assignment of a run goes to one agent. Assignment is the run's first: an M3 run's one
	// (its id the run's), whose copy the run is (B123, B130), or a units run's build, whose end is
	// its own (B120); nil for a run no agent took, and in the API's reads, which do not need it.
	AgentID *uuid.UUID
	// AgentName is the name of that agent's key, set by the API's reads only, as RequestedByName.
	AgentName  string
	Assignment *Assignment
	// ParentRun is the split run a part belongs to (B136), nil for any other run; Part is the
	// part's name and Shard which of its shards the run is. PartMergedAt is when the parent took
	// the part's end into its log and verdict (B138).
	ParentRun *uuid.UUID
	Part      string
	Shard     Shard
	// Files are a part's outputs or the closing part's inputs (B140), none for any other run.
	Files PartFiles
	// FilesManifest is what a run with files held when it was judged (FilesManifest).
	FilesManifest string
	PartMergedAt  *time.Time
	// JudgedOrder is the run's place in the order of its key's judged runs (B74), read with the
	// newest judged run of a key only: the newest of several keys' is the one that stands.
	JudgedOrder *int64
}

// IsUnits says whether the run is cut into units (B119): its assignments are its build and its
// units, never a command of its own.
func (r Run) IsUnits() bool { return r.Recipe.Units != nil }

// BuildAssigned answers the queued units run running on the agent take names with its
// build's assignment (B120, B123): one guarded move, the build a fresh assignment of the run with
// its payload. The run's agent is the one every unit of it runs on.
func (r Run) BuildAssigned(take Take, payload json.RawMessage) (Run, error) {
	if !r.IsUnits() {
		return Run{}, fmt.Errorf("run %s has no units to build: %w", r.ID, ErrInvalid)
	}
	moved, err := r.Assigned(take)
	if err != nil {
		return Run{}, err
	}
	build, err := uuid.NewV7()
	if err != nil {
		return Run{}, fmt.Errorf("an id for the build of run %s: %w", r.ID, err)
	}
	moved.Assignment = &Assignment{
		ID: build, Run: r.ID, Kind: AssignmentKindBuild, Agent: take.Agent, Session: take.Session, Fence: 1, State: AssignmentStateAssigned, Payload: payload,
	}
	return moved, nil
}

// Fence is the fence of the run's assignment, 0 for a run no agent took (B83).
func (r Run) Fence() int64 {
	if r.Assignment == nil {
		return 0
	}
	return r.Assignment.Fence
}

// TakenBy says whether the run's assignment was taken by the agent's process of session (B86).
func (r Run) TakenBy(session uuid.UUID) bool {
	return r.Assignment != nil && r.Assignment.Session == session
}

// heldBy says whether the run is running on agent's assignment of fence (B83).
func (r Run) heldBy(agent uuid.UUID, fence int64) bool {
	return r.State == RunStateRunning && r.Assignment != nil && r.Assignment.IsOf(agent, fence)
}

// DueRun is a split run with work left, with the state it was in as it was listed.
type DueRun struct {
	ID    uuid.UUID
	State RunState
}

// Take is a queued run's assignment to an agent (B83): the agent's key and the session of its
// process, when its slot was taken, and what the run executes under there: its manifest's digest
// of the image, the one the agent last reported for it (B91; empty for none, the agent's current
// digest then), the commit its workspace sits at and the agent's execution policy (B74).
type Take struct {
	Agent, Session  uuid.UUID
	Taken           time.Time
	ImageDigest     string
	WorkspaceCommit string
	ExecutionPolicy string
}

// Assigned answers the queued run running on the agent take names (B83): one guarded move with
// the fence raised, recording its manifest's digest, workspace commit and execution policy, which
// its key reads once it is judged (B74).
func (r Run) Assigned(take Take) (Run, error) {
	agent, session, digest := take.Agent, take.Session, take.ImageDigest
	if agent == uuid.Nil || session == uuid.Nil {
		return Run{}, fmt.Errorf("assign run %s without an agent: %w", r.ID, ErrInvalid)
	}
	if digest != "" && !imageDigestPattern.MatchString(digest) {
		return Run{}, violations{"digest": "an image digest such as sha256:<hex>"}.err()
	}
	if r.State != RunStateQueued {
		return Run{}, fmt.Errorf("assign run %s, which is %s: %w", r.ID, r.State, ErrConflict)
	}
	moved, err := r.moved(RunStateRunning)
	if err != nil {
		return Run{}, err
	}
	moved.AgentID = &agent
	moved.Assignment = &Assignment{
		ID: r.ID, Run: r.ID, Kind: AssignmentKindCommand, Agent: agent, Session: session, Fence: r.Fence() + 1, State: AssignmentStateAssigned,
		Moved: r.Moved(),
	}
	moved.ImageDigest, moved.WorkspaceCommit, moved.ExecutionPolicy = digest, take.WorkspaceCommit, r.Policy(take.ExecutionPolicy)
	moved.Stages.SlotGranted = &take.Taken // B99: the queue ends when the run's agent is taken
	return moved, nil
}

// MaximumReassignments bounds how often a run whose image moved is assigned again (B83): its fence
// counts its assignments, and the two steps a move off an agent adds (B176): the given up
// assignment's and the next agent's.
const MaximumReassignments = 3

// SummaryImageMissing begins the summary of a run whose image its executor does not hold, and
// SummaryImageNotPulled that of one whose pull failed.
const (
	SummaryImageMissing   = "the image is missing: "
	SummaryImageNotPulled = "the image cannot be pulled: "
)

// SummaryImagesMoved ends a run whose image moved at every assignment (B83).
const SummaryImagesMoved = "the images kept moving"

// SummaryPlanningFailed ends a units run whose build could not be planned for minutes (B143).
const SummaryPlanningFailed = "the planning kept failing"

// SummaryFilesLost is a run whose files no server left has (B166).
const SummaryFilesLost = "its files were lost with a server; start the run again"

// The summaries of a units run its planning ends (B143).
const (
	SummaryPlanChanged = "the run's plan changed between its queue and its build"
	SummaryNoAgent     = "no connected agent has the run's image under its execution policy"
)

// SummaryNoAgentTakesFiles ends a run that follows others while the connected agents that take its
// project are all from before files moved between parts (B168).
const SummaryNoAgentTakesFiles = "no connected agent takes the files of a part: update the agents"

// SummaryAgentsDraining ends a units run whose project only draining agents take (B143, B147).
func SummaryAgentsDraining(project string) string {
	return SummaryLine("every connected agent for project " + project + " is draining")
}

// SummaryNoAgentTakes ends a units run whose project no connected agent takes (B143, B158).
func SummaryNoAgentTakes(project string) string {
	return SummaryLine("no connected agent takes project " + project)
}

// ImageMoved answers the run of agent's assignment of fence, whose image the agent read as digest,
// not the manifest's (B83): assigned again to the same agent with that digest and its fence raised,
// or, assigned MaximumReassignments times again already, finished errored "the images kept moving".
// A run that is not running under that agent and fence any more is model.ErrConflict.
func (r Run) ImageMoved(agent uuid.UUID, fence int64, digest string) (Run, error) {
	if !r.heldBy(agent, fence) {
		return Run{}, fmt.Errorf("assign run %s of fence %d for agent %s again: it is %s with fence %d: %w", r.ID, fence, agent, r.State, r.Fence(), ErrConflict)
	}
	if !imageDigestPattern.MatchString(digest) {
		return Run{}, violations{"digest": "an image digest such as sha256:<hex>"}.err()
	}
	bound := int64(MaximumReassignments)
	if r.Moved() != nil {
		bound += movedFenceSteps
	}
	if r.Fence() > bound {
		return r.Finished(Outcome{Verdict: VerdictErrored, Summary: SummaryImagesMoved})
	}
	moved := r
	next := *r.Assignment // a new fence of the same assignment, assigned now (B83)
	next.Fence = r.Fence() + 1
	moved.Assignment, moved.ImageDigest = &next, digest
	return moved, nil
}

// FinishedOn answers the run finished as agent reported it under fence (B83): a report of another
// agent, of another assignment, or of a run that is not running, is model.ErrConflict. The fence
// names one assignment and so its session; a restarted agent reports its earlier session's
// outcome under that fence (B86). The digest is the image the agent ran (B91): an empty one
// leaves the run's digest unknown, so the record answers nothing from it (B74).
func (r Run) FinishedOn(verdict AgentVerdict) (Run, error) {
	// A run is finished by its command's verdict only: a build or a unit is its assignment's, which
	// its planning decides (B123).
	if !r.heldBy(verdict.Agent, verdict.Fence) || r.Assignment.Kind != AssignmentKindCommand || r.Assignment.ID != r.ID {
		return Run{}, fmt.Errorf("finish run %s of fence %d for agent %s: it is %s with fence %d: %w",
			r.ID, verdict.Fence, verdict.Agent, r.State, r.Fence(), ErrConflict)
	}
	if verdict.Digest != "" && !imageDigestPattern.MatchString(verdict.Digest) {
		return Run{}, violations{"digest": "an image digest such as sha256:<hex>"}.err()
	}
	moved, err := r.Finished(verdict.Outcome)
	if err != nil {
		return Run{}, err
	}
	moved.ImageDigest = verdict.Digest
	moved.Stages = moved.Stages.With(verdict.Stages)
	moved.Stages.LogBytes = new(verdict.LogBytes)  // the agent's log's length (B89)
	ended, err := r.Assignment.FinishedOn(verdict) // the run is its one assignment's copy (B123)
	if err != nil {
		return Run{}, err
	}
	moved.Assignment, moved.Load = &ended, ended.Load
	return moved, nil
}

// GivenUpOn answers the run of agent's assignment of fence finished errored with summary, as the
// leader ends it without its agent's verdict (B85, B86): a run that is not running under that agent
// and fence any more is model.ErrConflict, so the end is never written twice (B83).
func (r Run) GivenUpOn(end GiveUp) (Run, error) {
	if !r.heldBy(end.Agent, end.Fence) {
		return Run{}, fmt.Errorf("give up run %s of fence %d for agent %s: it is %s with fence %d: %w", r.ID, end.Fence, end.Agent, r.State, r.Fence(), ErrConflict)
	}
	moved, err := r.Finished(Outcome{Verdict: VerdictErrored, Summary: end.Summary})
	if err != nil {
		return Run{}, err
	}
	ended, err := r.Assignment.GivenUpOn(end) // the run is its copy (B123)
	if err != nil {
		return Run{}, err
	}
	moved.Assignment = &ended
	moved.Stages.Delivered = cmp.Or(moved.Stages.Delivered, end.Seen.Delivered) // what the leader saw of it (B99)
	return moved, nil
}

// AgentVerdict is an agent's report of a run's end: the agent, the fence of its assignment, the
// outcome and the digest of the image it ran (B83).
type AgentVerdict struct {
	Agent   uuid.UUID
	Fence   int64
	Outcome Outcome
	Digest  string
	// Stages are the run's stages the leader saw beside it (B99): its delivery, its report.
	Stages Stages
	// LogBytes is the length of the agent's log of the run (B89); AgentStages the stages it
	// reports, as it sent them (B99, read with W8e).
	LogBytes    int64
	AgentStages []byte
	// AgentLoad is the load on the command as the agent sent it, Load as the server read it (B133).
	AgentLoad []byte
	Load      *Load
	// SandboxKind is the sandbox the agent ran it in, `ready` or `cold`, as its accepted said; empty
	// when the leader did not see it.
	SandboxKind string
	// Unprepared is what the agent says of a sandbox it could not prepare, nil for none.
	Unprepared *Unprepared
}

// The summaries of a run the server ended on its own (B66).
const (
	SummaryNoPush = "no push received"
	// SummaryNotAccepted is a push that landed but could not be taken by the run's deadline: its
	// accept kept failing (B66, B68).
	SummaryNotAccepted = "the push could not be taken"
	// SummaryNotTaken is a run with ref whose intake did not queue it by its deadline (B66, B92).
	SummaryNotTaken        = "its commit could not be taken"
	SummaryServerRestarted = "the server restarted"
	// The ends of an agent's run that the leader decides (B82, B85, B86).
	SummaryLostAgent         = "lost the agent"
	SummaryAgentRestarted    = "the agent restarted"
	SummaryAgentRevoked      = "the agent's key was revoked"
	SummaryAgentDidNotReport = "the agent did not report"
	// SummaryRunEnded is a build's or unit's assignment still held when its run had ended (W11).
	SummaryRunEnded = "its run ended"
	// SummaryImageMovedSinceBuild is a unit whose image moved after its run's build (B121).
	SummaryImageMovedSinceBuild = "the image moved after the build"
)

// SummaryMaintenance is the summary of a run whose waiting deadline a collection's window moved
// and that got no push by it (B66, B117).
func SummaryMaintenance(until time.Time) string {
	return "the project's repository was under maintenance until " + until.UTC().Format(time.RFC3339) + " at the latest"
}

// RefName is the ref a run's snapshot is pushed to (B10).
func (r Run) RefName() string { return "refs/runs/" + r.ID.String() }

// Snapshot is the tree a run judges: the pushed commit and its tree.
type Snapshot struct {
	Commit string
	Tree   string
}

// Outcome is what a finished run reports: its verdict, the recipe's exit code when it exited,
// one summary line, and whether the recipe's timeout made it red (B132).
type Outcome struct {
	Verdict  Verdict
	ExitCode *int
	Summary  string
	TimedOut bool
}

// Queued answers the run queued with its snapshot: its push arrived. Queueing a run that is
// queued with the same snapshot answers it as it is (B66: the move is idempotent); another
// snapshot is model.ErrConflict.
func (r Run) Queued(snapshot Snapshot) (Run, error) {
	// a split run leaves queued in the transaction that queues it (B136)
	queued := r.State == RunStateQueued || r.Split() && r.State == RunStateRunning
	if queued && r.Commit == snapshot.Commit && r.Tree == snapshot.Tree {
		return r, nil
	}
	broken := violations{}
	if !objectIDPattern.MatchString(snapshot.Commit) {
		broken.add("commit", "a git object id")
	}
	if !objectIDPattern.MatchString(snapshot.Tree) {
		broken.add("tree", "a git object id")
	}
	if err := broken.err(); err != nil {
		return Run{}, err
	}
	if r.State == RunStateRunning { // only MoveOff takes a running run back to the queue (B176)
		return Run{}, fmt.Errorf("run %s is running, it cannot be queued with another snapshot: %w", r.ID, ErrConflict)
	}
	moved, err := r.moved(RunStateQueued)
	moved.Commit, moved.Tree = snapshot.Commit, snapshot.Tree
	return moved, err
}

// Start is what a run starts with: the digest of the image a sandbox took it with (B61), the
// tree and commit its workspace was checked out at, and the execution policy's fingerprint (B74).
type Start struct {
	ImageDigest     string
	Tree            string
	WorkspaceCommit string
	ExecutionPolicy string
}

// Started answers the run running, as start says. A run with a ref learns its tree here; a
// pushed run's tree is the pushed one and a checkout of another is refused.
func (r Run) Started(start Start) (Run, error) {
	broken := violations{}
	if !imageDigestPattern.MatchString(start.ImageDigest) {
		broken.add("imageDigest", "an image digest such as sha256:<hex>")
	}
	if !objectIDPattern.MatchString(start.Tree) || r.Tree != "" && start.Tree != r.Tree {
		broken.add("tree", "the full id of the tree checked out, the run's own when it has one")
	}
	if !objectIDPattern.MatchString(start.WorkspaceCommit) {
		broken.add("workspaceCommit", "the full id of the commit checked out")
	}
	if !policyPattern.MatchString(start.ExecutionPolicy) {
		broken.add("executionPolicy", "a fingerprint such as sha256:<hex>")
	}
	if err := broken.err(); err != nil {
		return Run{}, err
	}
	moved, err := r.moved(RunStateRunning)
	if err != nil {
		return Run{}, err
	}
	moved.ImageDigest, moved.Tree = start.ImageDigest, start.Tree
	moved.WorkspaceCommit, moved.ExecutionPolicy = start.WorkspaceCommit, r.Policy(start.ExecutionPolicy)
	return moved, nil
}

// policyPattern is an execution policy's fingerprint.
var policyPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// Finished answers the run finished with its outcome (B63): green exited 0; red exited otherwise
// or ran into its timeout; errored is the infrastructure's and may not have run at all, so only
// an errored run finishes from waiting or queued.
func (r Run) Finished(outcome Outcome) (Run, error) {
	if err := outcome.validate(); err != nil {
		return Run{}, err
	}
	// A units run's planning judges it while it is queued: a pattern that selects nothing, or a
	// package no plan can name, is red (B120).
	planned := r.IsUnits() && r.State == RunStateQueued && outcome.Verdict == VerdictRed
	if (r.State == RunStateWaiting || r.State == RunStateQueued) && outcome.Verdict != VerdictErrored && !planned {
		return Run{}, fmt.Errorf("run %s never ran, it can only be errored: %w", r.ID, ErrConflict)
	}
	moved, err := r.moved(RunStateFinished)
	moved.Verdict, moved.ExitCode, moved.Summary = outcome.Verdict, outcome.ExitCode, outcome.Summary
	moved.TimedOut = outcome.TimedOut
	if err == nil && moved.Assignment != nil && moved.Assignment != r.Assignment {
		moved.Assignment.Outcome = outcome // the assignment this move ended
	}
	return moved, err
}

// ExpiredUnderMaintenance answers a waiting run whose deadline a collection's window moved
// finished errored, its summary naming the window's end (B66, B117): a pushed run finishes
// without a commit.
func (r Run) ExpiredUnderMaintenance() (Run, error) {
	if r.State != RunStateWaiting || r.MaintenanceUntil == nil {
		return Run{}, fmt.Errorf("run %s is %s, only a waiting run a window refused ends under maintenance: %w", r.ID, r.State, ErrConflict)
	}
	return r.Finished(Errored(SummaryMaintenance(*r.MaintenanceUntil)))
}

// Cancelled answers the run cancelled by caller, who must be its requester or an admin.
func (r Run) Cancelled(caller Caller) (Run, error) {
	if !CanCancel(r, caller) {
		return Run{}, fmt.Errorf("cancel run %s: %w", r.ID, ErrPermissionDenied)
	}
	moved, err := r.moved(RunStateCancelled)
	moved.CancelledBy = &caller.KeyID
	return moved, err
}

// Aborted answers the run cancelled by the server itself, with the reason as its summary: a run
// that waited too long for its push (B66). It names no one as canceller and has no verdict.
func (r Run) Aborted(reason string) (Run, error) {
	if reason == "" || reason != SummaryLine(reason) {
		return Run{}, &ValidationError{Fields: map[string]string{"summary": "one line of valid UTF-8, at most 500 bytes"}}
	}
	moved, err := r.moved(RunStateCancelled)
	moved.Summary = reason
	return moved, err
}

// CanCancel says whether caller may cancel the run: its requester or an admin.
func CanCancel(run Run, caller Caller) bool {
	return caller.IsAdmin() || run.RequestedBy == caller.KeyID
}

func (r Run) moved(next RunState) (Run, error) {
	if !r.State.CanBecome(next) {
		return Run{}, fmt.Errorf("run %s is %s, it cannot become %s: %w", r.ID, r.State, next, ErrConflict)
	}
	moved := r
	moved.State = next
	if next.Ended() && r.Assignment != nil && r.Assignment.Held() {
		// a run that ends without its agent's verdict ends its assignment with it: given up by the
		// leader (B85, B86, a cancel); FinishedOn marks the agent's verdict finished instead
		ended := *r.Assignment
		ended.State = AssignmentStateGivenUp
		moved.Assignment = &ended
	}
	return moved, nil
}

func (o Outcome) validate() error {
	broken := violations{}
	switch o.Verdict {
	case VerdictGreen:
		if o.ExitCode == nil || *o.ExitCode != 0 {
			broken.add("exitCode", "0 for a green run")
		}
	case VerdictRed:
		if o.ExitCode != nil && *o.ExitCode == 0 {
			broken.add("exitCode", "not 0 for a red run")
		}
	case VerdictErrored:
	default:
		broken.add("verdict", "green, red or errored")
	}
	if o.TimedOut && o.Verdict != VerdictRed {
		broken.add("timedOut", "only a red run")
	}
	if o.Summary != SummaryLine(o.Summary) {
		broken.add("summary", "one line of valid UTF-8, at most 500 bytes")
	}
	return broken.err()
}

// TimedOut is the outcome of a recipe that ran into its timeout: red (B63), marked so that it
// is told from a red by exit status (B132).
func TimedOut(timeout time.Duration) Outcome {
	return Outcome{Verdict: VerdictRed, TimedOut: true, Summary: fmt.Sprintf("timed out after %d s", int(timeout/time.Second))}
}

// SummaryLine cuts text to what a run's summary holds: its first line, at most 500 bytes of
// valid UTF-8 without NUL, never splitting a character.
func SummaryLine(text string) string {
	line, _, _ := strings.Cut(cleanText(text), "\n")
	line = strings.TrimSuffix(line, "\r")
	if len(line) <= maximumSummaryLength {
		return line
	}
	cut := maximumSummaryLength
	for !utf8.RuneStart(line[cut]) {
		cut--
	}
	return line[:cut]
}

// NewRun is a run to request: the project and recipe by name, and the commit when the caller's
// commit is on the project's origin already (B11).
type NewRun struct {
	Project string
	Recipe  string
	Ref     *string
	Fresh   bool // execute whatever the record holds (B74)
	First   bool // go first within the project (B174)
	Last    bool // go behind all other waiting work (B174)
	// RequestID is the client's id of this request, nil without one: a request repeated with the
	// same key, project and request id answers the run the first one created (B131).
	RequestID *uuid.UUID
	// Line names where the caller works, empty for none: queued, the run replaces the older runs
	// of its line that have not started (B127, B142).
	Line string
}

// linePattern is a line: the hex of a SHA-256.
var linePattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// SummarySuperseded is the summary of a run that run replaced before it started (B142).
func SummarySuperseded(run uuid.UUID) string { return "superseded by run " + run.String() }

// Validate names the fields of the run that break a rule.
func (r NewRun) Validate() error {
	broken := violations{}
	if r.Project == "" {
		broken.add("project", "required")
	}
	if r.Recipe == "" {
		broken.add("recipe", "required")
	}
	if r.Ref != nil && !objectIDPattern.MatchString(*r.Ref) {
		broken.add("ref", "a commit hash: 40 or 64 lower-case hex digits")
	}
	if r.RequestID != nil && *r.RequestID == uuid.Nil {
		broken.add("requestId", "a UUID other than the nil UUID")
	}
	if r.Line != "" && !linePattern.MatchString(r.Line) {
		broken.add("line", "64 lower-case hex digits")
	}
	if r.First && r.Last {
		broken.add("last", "cannot be combined with first")
	}
	return broken.err()
}

// RequestedRun is a run just requested, with the push token that is shown this once; empty for
// a run that waits for no push.
type RequestedRun struct {
	Run
	PushToken string
}

// Answerable says whether the record may answer the run (B74): never a `full` recipe, which runs
// everything, and never a run asked for fresh.
func (r Run) Answerable() bool {
	return !r.Fresh && r.Recipe.Kind != RecipeKindFull
}

// AnswerKey is what an earlier run must share with a run to answer it (B74): project, tree, the
// commit its workspace sits at, image digest, execution policy, and the recipe's command, kind
// and timeout.
type AnswerKey struct {
	Project         uuid.UUID
	Tree            string
	WorkspaceCommit string
	ImageDigest     string
	ExecutionPolicy string
	Command         []string
	Units           string // the recipe's canonical units declaration (B119, B130), "" for a command
	Kind            RecipeKind
	Timeout         time.Duration
	Shard           Shard // the zero value for a run that is no shard (B137)
}

// LockID is the key's number for the database's advisory lock that orders an answer and the
// finish of an executed run of the same key (B74): equal keys, equal numbers.
func (k AnswerKey) LockID() int64 {
	hash := fnv.New64a()
	_, _ = fmt.Fprintf(hash, "%s\x00%s\x00%s\x00%s\x00%s\x00%q\x00%s\x00%d", k.Project, k.Tree, k.WorkspaceCommit, k.ImageDigest,
		k.ExecutionPolicy, k.Command, k.Kind, k.Timeout) // a hash.Hash never fails to write
	if k.Units != "" {
		_, _ = fmt.Fprintf(hash, "\x00%s", k.Units) // a command recipe's number stays what it was
	}
	if k.Shard.Total != 0 {
		_, _ = fmt.Fprintf(hash, "\x00%d/%d", k.Shard.Index, k.Shard.Total)
	}
	return int64(hash.Sum64()) //nolint:gosec // G115: the lock's number is the hash's bits
}

// AnswerKey is the key the run was executed under (B74), from what it recorded when it started.
func (r Run) AnswerKey() AnswerKey {
	return AnswerKey{
		Project: r.ProjectID, Tree: r.Tree, WorkspaceCommit: r.WorkspaceCommit, ImageDigest: r.ImageDigest, ExecutionPolicy: r.ExecutionPolicy,
		Command: r.Recipe.Command, Units: r.Recipe.UnitsCanonical(), Kind: r.Recipe.Kind, Timeout: r.Recipe.Timeout, Shard: r.Shard,
	}
}

// Answered answers the queued run with the verdict of source, an executed green run of its key
// (B74): finished green at once, without a sandbox, with the tree and digest of the key, the
// source named and the time the answer saved, the source's execution time. now is the answer's
// time, for the summary's age.
func (r Run) Answered(source Run, key AnswerKey, now time.Time) (Run, error) {
	if source.State != RunStateFinished || source.Verdict != VerdictGreen || source.AnsweredFrom != nil || source.FinishedAt == nil {
		return Run{}, fmt.Errorf("run %s cannot answer: it is no executed green run: %w", source.ID, ErrInvalid)
	}
	if r.State != RunStateQueued {
		return Run{}, fmt.Errorf("run %s is %s, only a queued run is answered: %w", r.ID, r.State, ErrConflict)
	}
	if !r.Answerable() {
		return Run{}, fmt.Errorf("run %s is not answered from the record: %w", r.ID, ErrInvalid)
	}
	saved := 0
	if source.StartedAt != nil {
		saved = min(maximumSavedSeconds, max(0, int(source.FinishedAt.Sub(*source.StartedAt)/time.Second)))
	}
	moved, err := r.moved(RunStateFinished)
	if err != nil {
		return Run{}, err
	}
	moved.Verdict, moved.ExitCode = VerdictGreen, new(0)
	moved.Tree, moved.ImageDigest = key.Tree, key.ImageDigest
	moved.WorkspaceCommit, moved.ExecutionPolicy = key.WorkspaceCommit, key.ExecutionPolicy
	moved.AnsweredFrom, moved.SavedSeconds = &source.ID, &saved
	// The whole id: a UUIDv7's first digits are its time, the same for the runs of a minute.
	moved.Summary = SummaryLine(fmt.Sprintf("answered from run %s, green %s ago", source.ID, roughAge(now.Sub(*source.FinishedAt))))
	return moved, nil
}

// AnswerLine is the log of a run answered from the record (B74): one line that names the source
// and how to read its log.
func (r Run) AnswerLine() string {
	return fmt.Sprintf("[builder] %s: the same tree, recipe and image were green there (design B74); its log: builder log --source %s\n", r.Summary, r.ID)
}

// maximumSavedSeconds bounds the time an answer saved, as the database does: a day.
const maximumSavedSeconds = 86400

// roughAge says a duration in its largest unit, for a person; a negative one, from clocks that
// differ, is none.
func roughAge(age time.Duration) string {
	age = max(age, 0)
	switch {
	case age < time.Minute:
		return fmt.Sprintf("%d s", int(age/time.Second))
	case age < time.Hour:
		return fmt.Sprintf("%d min", int(age/time.Minute))
	case age < 48*time.Hour:
		return fmt.Sprintf("%d h", int(age/time.Hour))
	default:
		return fmt.Sprintf("%d d", int(age/(24*time.Hour)))
	}
}

// FirstLead is how much earlier a first run takes its turn within its project than it was queued
// (B174): it passes what waits less than this long, never anything older. Half an hour, since a
// queue of several long runs keeps work waiting for more than a quarter of an hour, and that is
// the work a first run is meant to pass.
const FirstLead = 30 * time.Minute

// RankedAt is what waiting work queued at queued takes its turn by within its own project: a
// first run's as if FirstLead older (B174).
func RankedAt(queued time.Time, first bool) time.Time {
	if first {
		return queued.Add(-FirstLead)
	}
	return queued
}

// TurnAt is the time a run that is queued since queued takes its turn at a free slot by (B139):
// a part's split run's, so what the split run still has to run goes before every run queued after
// it, its closing part too.
func (r Run) TurnAt(queued time.Time) time.Time { return cmp.Or(r.SplitQueuedAt, queued) }

// WaitingFor is what a waiting run waits for (B113).
type WaitingFor string

// The things a run waits for: the push of its snapshot, or the commit of its ref, which a fetch
// of the origin brings.
const (
	WaitingForPush   WaitingFor = "push"
	WaitingForCommit WaitingFor = "commit"
)

// WaitingFor answers what a waiting run waits for, "" for a run that does not wait.
func (r Run) WaitingFor() WaitingFor {
	switch {
	case r.State != RunStateWaiting:
		return ""
	case r.Pushed:
		return WaitingForPush
	}
	return WaitingForCommit
}
