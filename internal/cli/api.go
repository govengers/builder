package cli

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/pkg/api"
)

// API is what the verbs need of the server's API ("API of M1" in docs/design.md).
type API interface {
	RequestRun(ctx context.Context, request RunRequest) (RequestedRun, error)
	Run(ctx context.Context, id string) (Run, error)
	// WatchRun answers the run as it is and again after each change, until ctx ends or the watch
	// fails, which closes the channel.
	WatchRun(ctx context.Context, id string) (<-chan Run, error)
	CancelRun(ctx context.Context, id string) (Run, error)
	Runs(ctx context.Context, filter RunFilter) ([]Run, error)
	// RunParts are the parts of a split run in declared order, none of any other run.
	RunParts(ctx context.Context, id string) ([]Run, error)
	// FirstFailure waits until the run names its first red unit (design B124) and answers it; an
	// error once it cannot tell, or ctx ends.
	FirstFailure(ctx context.Context, id string) (*api.FirstFailure, error)
}

// RunState is where a run is (B62).
type RunState string

// The states of a run.
const (
	RunStateWaiting   RunState = "waiting"
	RunStateQueued    RunState = "queued"
	RunStateRunning   RunState = "running"
	RunStateFinished  RunState = "finished"
	RunStateCancelled RunState = "cancelled"
)

// Verdict is the answer of a finished run (B14).
type Verdict string

// The verdicts of a finished run.
const (
	VerdictGreen   Verdict = "green"
	VerdictRed     Verdict = "red"
	VerdictErrored Verdict = "errored"
)

// Run is a run as the API answers it; the JSON names are the API's, so `--json` prints a run as
// the server describes it.
type Run struct {
	ID          string     `json:"id"`
	Project     string     `json:"project"`
	Recipe      string     `json:"recipe"`
	State       RunState   `json:"state"`
	Verdict     Verdict    `json:"verdict,omitempty"`
	Commit      string     `json:"commit,omitempty"`
	Tree        string     `json:"tree,omitempty"`
	ExitCode    *int       `json:"exitCode,omitempty"`
	TimedOut    bool       `json:"timedOut,omitempty"`
	Summary     string     `json:"summary,omitempty"`
	CreatedAt   time.Time  `json:"createdAt"`
	QueuedAt    *time.Time `json:"queuedAt,omitempty"`
	StartedAt   *time.Time `json:"startedAt,omitempty"`
	FinishedAt  *time.Time `json:"finishedAt,omitempty"`
	CancelledAt *time.Time `json:"cancelledAt,omitempty"`
	// Moved is why the run left its first agent, nil for one that did not move.
	Moved *api.MovedItem `json:"moved,omitempty"`
	// FirstFailure is a units run's first red unit (design B124), nil without one.
	FirstFailure *api.FirstFailure `json:"firstFailure,omitempty"`
	// StageDurations are the server's times of the stages the run passed (design B8).
	StageDurations []StageDuration `json:"stageDurations,omitempty"`
	// ParentRun is the split run a part belongs to (design B136), Part its name, ShardIndex and
	// ShardTotal which shard of the part it is; all empty for a run that is no part.
	ParentRun  string `json:"-"`
	Part       string `json:"-"`
	ShardIndex *int   `json:"-"`
	ShardTotal *int   `json:"-"`
	// Split is a run whose recipe is split into parts, Declared what a split run declares.
	Split    bool             `json:"-"`
	Declared []api.RecipePart `json:"-"`
	// AgentID is the agent that executed the run, empty where none did.
	AgentID string `json:"-"`
	// Load is the load on the run's command (design B133), nil when unknown.
	Load *api.RunLoad `json:"load,omitempty"`
	// Replayed is a run answered from the record (design B74): green from SourceRun, which saved
	// SavedSeconds of execution.
	Replayed     bool   `json:"replayed"`
	SourceRun    string `json:"sourceRun,omitempty"`
	SavedSeconds *int   `json:"savedSeconds,omitempty"`
	// Agent is the name of the agent the run was assigned to, empty for a run no agent took.
	Agent string `json:"agent,omitempty"`
	// MaintenanceUntil is the end, at the latest, of the object collection's window that refused
	// a push of the run while it waited (design B117).
	MaintenanceUntil *time.Time `json:"maintenanceUntil,omitempty"`
	// WaitingFor is what a waiting run waits for, "push" or "commit" (design B113), empty for a run
	// that does not wait; WaitingFailure why the last fetch of the origin failed meanwhile.
	WaitingFor     string `json:"waitingFor,omitempty"`
	WaitingFailure string `json:"waitingFailure,omitempty"`
}

// StageDuration is how long a run spent in one stage on the server (design B8).
type StageDuration struct {
	Stage        string `json:"stage"`
	Milliseconds int64  `json:"milliseconds"`
}

// RunRequest asks for a run of a project's recipe; Ref is a commit on the project's origin, or
// empty for a run that waits for its snapshot (B11). Fresh executes the run even when the record
// could answer it (B74).
type RunRequest struct {
	Project string
	Recipe  string
	Ref     string
	Fresh   bool
	First   bool
	// Last puts the run behind all other waiting work (B174).
	Last bool
	// Line is where the caller works (B127), empty to replace no run.
	Line string
	// RequestID names the request in all its attempts and repeats: the server answers every
	// request with one id with the run the first one created (B131). It is required.
	RequestID uuid.UUID
	// FinishAttempts keeps an ended context from cutting an attempt on its way, so that the
	// caller learns of the run it made. It ends the wait before the next attempt, unless the
	// server may have made the run already: then the request is tried for a while longer.
	FinishAttempts bool
	// Lost, when set, hears once that an attempt failed and is sent again, and for how long.
	Lost func(cause error, patience time.Duration)
	// Searching, when set, hears once that the request goes on after its context ended, because
	// the server may have made the run, and for how long at most.
	Searching func(recovery time.Duration)
	// Back, when set, hears of the answer that follows a Lost.
	Back func()
	// Alone sends one request at a time: no second one beside a request whose answer is late
	// (B181). The repeat that asks for a new push token sets it.
	Alone bool
}

// RequestedRun is a run just requested: the ref its snapshot goes to and the push token, which
// the server shows this once and which is empty for a run with a ref.
type RequestedRun struct {
	Run       Run
	RefName   string
	PushToken string
}

// RunFilter narrows the list of runs; an empty field does not filter.
type RunFilter struct {
	Project string
	State   RunState
}
