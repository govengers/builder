// Package api holds the payload types of the builder API (API-004): what the livewire registry
// answers and accepts, and so what the generated Go client and CLI carry. It imports nothing of
// the server.
package api

import (
	"time"

	"github.com/google/uuid"
)

// Role is what an API key may do.
type Role string

// The roles of an API key.
const (
	RoleAdmin  Role = "admin"
	RoleMember Role = "member"
	RoleAgent  Role = "agent"
)

// Roles are every role, in the order the generated clients list them.
func Roles() []Role { return []Role{RoleAdmin, RoleMember, RoleAgent} }

// RecipeKind says how much a recipe runs (design B13).
type RecipeKind string

// The kinds of a recipe.
const (
	RecipeKindCheck RecipeKind = "check"
	RecipeKindFull  RecipeKind = "full"
)

// RecipeKinds are every kind, in the order the generated clients list them.
func RecipeKinds() []RecipeKind { return []RecipeKind{RecipeKindCheck, RecipeKindFull} }

// RunState is where a run is.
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

// WaitingFor is what a waiting run waits for (design B113).
type WaitingFor string

// The things a run waits for: the push of its snapshot, or the commit of its ref, which a fetch
// of the project's origin brings.
const (
	WaitingForPush   WaitingFor = "push"
	WaitingForCommit WaitingFor = "commit"
)

// WaitingFors are both, in the order the generated clients list them.
func WaitingFors() []WaitingFor { return []WaitingFor{WaitingForPush, WaitingForCommit} }

// Verdict is the answer of a finished run (design B14).
type Verdict string

// The verdicts of a finished run.
const (
	VerdictGreen   Verdict = "green"
	VerdictRed     Verdict = "red"
	VerdictErrored Verdict = "errored"
)

// Verdicts are every verdict, in the order the generated clients list them.
func Verdicts() []Verdict { return []Verdict{VerdictGreen, VerdictRed, VerdictErrored} }

// Recipe is what the server runs to judge a tree: a command, an argument list, never a shell
// line, units the run is cut into (design B119), or named parts it is split into (design B135),
// exactly one of the three. A recipe with units or parts has command null; timeoutSeconds bounds
// the run, units.timeoutSeconds one unit, and is every part's default.
type Recipe struct {
	Name    string       `json:"name" validate:"required"`
	Command []string     `json:"command"`
	Units   *RecipeUnits `json:"units,omitempty"`
	Parts   []RecipePart `json:"parts,omitempty" validate:"omitempty,dive"`
	// Closing runs after every part ended green, one more part named closing (design B140).
	Closing        *RecipeClosing `json:"closing,omitempty"`
	TimeoutSeconds int            `json:"timeoutSeconds" validate:"required,min=1,max=86400"`
	Kind           RecipeKind     `json:"kind" validate:"required,oneof=check full"`
}

// RecipePart is one part of a split recipe (design B135): a run of its own with this command, or
// shards of it, each told which one it is by BUILDER_SHARD_INDEX (from 1) and BUILDER_SHARD_TOTAL.
type RecipePart struct {
	Name    string   `json:"name" validate:"required"`
	Command []string `json:"command" validate:"required"`
	// Shards is how many runs the part makes, 1 when unset.
	Shards *int `json:"shards,omitempty" validate:"omitempty,min=1,max=32"`
	// TimeoutSeconds bounds the part's command, the recipe's when unset.
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty" validate:"omitempty,min=1,max=86400"`
	// Image is the sandbox image of the part's runs, the project's when unset.
	Image string `json:"image,omitempty" validate:"omitempty,max=255"`
	// Outputs are the files the closing part reads: path.Match patterns relative to /workspace.
	Outputs []string `json:"outputs,omitempty" validate:"omitempty,max=20"`
	// Inputs, when set, are all the part's run holds of the tree (design B141): 1 to 50 paths,
	// each a path.Match pattern relative to /workspace, ending in "/..." for a subtree.
	Inputs []string `json:"inputs,omitempty"`
	// TargetSeconds is how long the part's longest shard should take: the server then chooses the
	// count of shards from recorded times, at most shards.
	TargetSeconds *int `json:"targetSeconds,omitempty" validate:"omitempty,min=1,max=86400"`
	// Needs names parts declared before this one whose outputs it is given: it is queued once they
	// ended green.
	Needs []string `json:"needs,omitempty" validate:"omitempty,min=1,max=4,dive,required"`
}

// RecipeClosing is the part of a split recipe that runs after the others (design B140).
type RecipeClosing struct {
	Command []string `json:"command" validate:"required"`
	// TimeoutSeconds bounds the closing command, the recipe's when unset.
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty" validate:"omitempty,min=1,max=86400"`
}

// UnitKind is how a recipe's run is cut into units (design B119): Go's test binaries.
type UnitKind string

// The kinds of units.
const UnitKindGo UnitKind = "go"

// UnitKinds are every kind of units, in the order the generated clients list them.
func UnitKinds() []UnitKind { return []UnitKind{UnitKindGo} }

// UnitFlag is a flag a recipe's units may carry (design B119): -race for the build, -shuffle=on
// and -short for the run.
type UnitFlag string

// The flags of a recipe's units.
const (
	UnitFlagRace    UnitFlag = "-race"
	UnitFlagShuffle UnitFlag = "-shuffle=on"
	UnitFlagShort   UnitFlag = "-short"
)

// UnitFlags are every flag of a recipe's units, in the order the generated clients list them.
func UnitFlags() []UnitFlag { return []UnitFlag{UnitFlagRace, UnitFlagShuffle, UnitFlagShort} }

// RecipeUnits is a recipe's units declaration (design B119): the package patterns to test
// ("./..." or "./dir", "./dir/..."), the build tags, flags of -race, -shuffle=on and -short, one
// unit's timeout (0: 600 s, or the recipe's when shorter), per package pattern more paths of the
// tree its tests read (B121), and the package patterns whose units never replay.
type RecipeUnits struct {
	Kind           UnitKind            `json:"kind" validate:"required,oneof=go"`
	Packages       []string            `json:"packages" validate:"required,min=1"`
	Tags           []string            `json:"tags,omitempty"`
	Flags          []UnitFlag          `json:"flags,omitempty"`
	TimeoutSeconds int                 `json:"timeoutSeconds,omitempty"`
	Inputs         map[string][]string `json:"inputs,omitempty"`
	Uncached       []string            `json:"uncached,omitempty"`
}

// ProjectItem is a project as every read answers it; Name is a slug that never changes, the
// project's name in its git URL /git/<name>.git and in the API (design B60).
type ProjectItem struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Image     string    `json:"image"`
	OriginURL *string   `json:"originUrl"`
	Recipes   []Recipe  `json:"recipes"`
	// DefaultBranch is the origin's branch the pool's base and the warm runs follow (design B110),
	// required with an https origin; ProtectedBranches are the patterns whose branches give trust,
	// each with at most one *, which matches within one path component (empty: the default branch
	// alone); WarmRecipes are run ahead on every new head of the default branch.
	DefaultBranch     *string  `json:"defaultBranch"`
	ProtectedBranches []string `json:"protectedBranches"`
	WarmRecipes       []string `json:"warmRecipes"`
	// MaximumRunning is the most runs of the project that execute at once (design B139), null for
	// no limit.
	MaximumRunning *int `json:"maximumRunning"`
	// OriginCredential says whether a private origin's credential is set, never the credential
	// (design B110); OriginWebhookSecretRotatedAt when the webhook secret was last made.
	OriginCredential             OriginCredentialState `json:"originCredential"`
	OriginWebhookSecretRotatedAt *time.Time            `json:"originWebhookSecretRotatedAt"`
	CreatedBy                    uuid.UUID             `json:"createdBy"`
	UpdatedBy                    uuid.UUID             `json:"updatedBy"`
	CreatedAt                    time.Time             `json:"createdAt"`
	UpdatedAt                    time.Time             `json:"updatedAt"`
}

// OriginCredentialState is what the API answers of a credential: whether it is set and since
// when, or when and why it was cleared (design B110: a change of the origin's host clears it).
type OriginCredentialState struct {
	Set       bool       `json:"set"`
	SetAt     *time.Time `json:"setAt"`
	ClearedAt *time.Time `json:"clearedAt"`
	Reason    *string    `json:"reason"`
}

// OriginCredential is a private origin's credential as an admin writes it; it is sealed at rest and
// never answered (design B110).
type OriginCredential struct {
	User  string `json:"user" validate:"required"`
	Token string `json:"token" validate:"required"`
}

// OriginWebhookSecretItem is a new webhook secret, shown once (design B110).
type OriginWebhookSecretItem struct {
	Project     string     `json:"project"`
	Secret      string     `json:"secret"`
	FormerUntil *time.Time `json:"formerUntil"`
}

// CreateProjectRequest creates a project.
type CreateProjectRequest struct {
	Name              string   `json:"name" validate:"required"`
	Image             string   `json:"image" validate:"required"`
	OriginURL         *string  `json:"originUrl,omitempty"`
	Recipes           []Recipe `json:"recipes,omitempty" validate:"dive"`
	DefaultBranch     *string  `json:"defaultBranch,omitempty"`
	ProtectedBranches []string `json:"protectedBranches,omitempty"`
	WarmRecipes       []string `json:"warmRecipes,omitempty"`
}

// UpdateProjectRequest changes the fields it carries; clearOriginUrl removes the origin with its
// default branch, protected branches and warm recipes; an empty defaultBranch clears it (refused
// while the origin is https); recipes replaces the recipes; protectedBranches and warmRecipes,
// when present, replace their lists, and an empty list clears one: in Go &[]string{}, while a
// pointer to a nil slice is sent as null, which leaves the list.
type UpdateProjectRequest struct {
	Image             *string   `json:"image,omitempty"`
	OriginURL         *string   `json:"originUrl,omitempty"`
	ClearOriginURL    bool      `json:"clearOriginUrl,omitempty"`
	Recipes           []Recipe  `json:"recipes,omitempty" validate:"omitempty,dive"`
	DefaultBranch     *string   `json:"defaultBranch,omitempty"`
	ProtectedBranches *[]string `json:"protectedBranches,omitempty"`
	WarmRecipes       *[]string `json:"warmRecipes,omitempty"`
	// MaximumRunning sets the most runs of the project that execute at once, 1 to 1000;
	// clearMaximumRunning removes the limit.
	MaximumRunning      *int `json:"maximumRunning,omitempty"`
	ClearMaximumRunning bool `json:"clearMaximumRunning,omitempty"`
	// OriginCredential sets a private origin's credential; clearOriginCredential removes it.
	OriginCredential      *OriginCredential `json:"originCredential,omitempty"`
	ClearOriginCredential bool              `json:"clearOriginCredential,omitempty"`
	// ClearOriginWebhookSecret removes the webhook secret and the former one; rotateOriginWebhookSecret
	// makes a new one.
	ClearOriginWebhookSecret bool `json:"clearOriginWebhookSecret,omitempty"`
}

// ProjectParameters name one project.
type ProjectParameters struct {
	Name string `path:"name"`
}

// ProjectRoomItem says whether a project's runs wait for room: agents take the project and none of
// them has room on its disk. Which agents those are only the agents' list tells, to admins.
type ProjectRoomItem struct {
	NoRoom bool `json:"noRoom"`
}

// RunItem is a run as every read answers it. Command, timeoutSeconds, kind and image are what the
// run copied when it was requested (design B61); imageDigest is null until a sandbox started.
// Verdict and the times of the states it has not reached are null; exitCode is null until the
// recipe exited; createdAt is the request's time.
type RunItem struct {
	ID      uuid.UUID    `json:"id"`
	Project string       `json:"project"`
	Recipe  string       `json:"recipe"`
	Command []string     `json:"command"`
	Units   *RecipeUnits `json:"units,omitempty"`
	Parts   []RecipePart `json:"parts,omitempty"`
	// FirstFailure is a units run's first red unit (B124), absent while it has none.
	FirstFailure *FirstFailure `json:"firstFailure,omitempty"`
	// ParentRun is the split run a part belongs to (design B136), Part its name, ShardIndex and
	// ShardTotal which shard of the part it is.
	ParentRun      *uuid.UUID `json:"parentRun"`
	Part           *string    `json:"part"`
	ShardIndex     *int       `json:"shardIndex"`
	ShardTotal     *int       `json:"shardTotal"`
	TimeoutSeconds int        `json:"timeoutSeconds"`
	Kind           RecipeKind `json:"kind"`
	Image          string     `json:"image"`
	ImageDigest    *string    `json:"imageDigest"`
	State          RunState   `json:"state"`
	Verdict        *Verdict   `json:"verdict"`
	Commit         *string    `json:"commit"`
	Tree           *string    `json:"tree"`
	ExitCode       *int       `json:"exitCode"`
	// TimedOut is a red run its recipe's timeout ended (B132).
	TimedOut    bool      `json:"timedOut"`
	Summary     string    `json:"summary"`
	RequestedBy uuid.UUID `json:"requestedBy"`
	// RequestedByName is the name of the key that requested the run.
	RequestedByName string     `json:"requestedByName"`
	CancelledBy     *uuid.UUID `json:"cancelledBy"`
	CreatedAt       time.Time  `json:"createdAt"`
	QueuedAt        *time.Time `json:"queuedAt"`
	StartedAt       *time.Time `json:"startedAt"`
	FinishedAt      *time.Time `json:"finishedAt"`
	CancelledAt     *time.Time `json:"cancelledAt"`
	ServerVersion   *string    `json:"serverVersion"`
	// Stages are the boundaries the run passed between its states and what was measured on the
	// way; stageDurations how long it spent in each stage both of whose ends it reached (design
	// B8), in the order a run passes them.
	Stages         RunStages       `json:"stages"`
	StageDurations []StageDuration `json:"stageDurations"`
	// Fresh is a run that executes whatever the record holds; Replayed one answered from the
	// record (design B74): green from SourceRun, an executed run, which saved SavedSeconds.
	Fresh bool `json:"fresh"`
	// First is a run that goes first within its project (design B174).
	First bool `json:"first"`
	// Last is a run that goes behind all other waiting work, and waits while other work is on its
	// way (design B174).
	Last         bool       `json:"last"`
	Replayed     bool       `json:"replayed"`
	SourceRun    *uuid.UUID `json:"sourceRun"`
	SavedSeconds *int       `json:"savedSeconds"`
	// FilesPrunedAt is when housekeeping took the run's log and its accepted ref (design B75); the
	// run's record stays, its log is gone.
	FilesPrunedAt *time.Time `json:"filesPrunedAt"`
	// MaintenanceUntil is the end, at the latest, of the object collection's window that refused
	// a push of the run while it waited (design B117): its waiting deadline lies past it.
	MaintenanceUntil *time.Time `json:"maintenanceUntil"`
	// WaitingFor is what a waiting run waits for (design B113), null for a run that does not
	// wait. WaitingFailure is why the last fetch of the origin failed while the run waits for its
	// commit, a short class without the origin's own text; null when none failed. Only the read
	// of one run answers it.
	WaitingFor     *WaitingFor `json:"waitingFor"`
	WaitingFailure *string     `json:"waitingFailure"`
	// AgentID is the key of the agent the run was assigned to (design B83), null for a run no
	// agent took (it waits, was answered from the record, or the server executed it itself).
	AgentID *uuid.UUID `json:"agentId"`
	// Moved is why the run left its first agent, which could not prepare its sandbox, so its
	// command never started; null for a run that did not move.
	Moved *MovedItem `json:"moved"`
	// AgentName is the name of that agent's key, null with agentId.
	AgentName *string `json:"agentName"`
	// Load is the load on the run's command (design B133), null when unknown: a run no agent
	// executed to its command's end.
	Load *RunLoad `json:"load"`
}

// RunLoad is the load an agent measured on a run's command (design B133); null fields are
// unknown.
type RunLoad struct {
	CPUSeconds *float64 `json:"cpuSeconds"`
	CPULimit   *float64 `json:"cpuLimit"`
	// ThrottledPercent is the share of the scheduler's periods in which the CPU limit held the
	// command back: the figure for its own limit.
	ThrottledPercent *float64 `json:"throttledPercent"`
	// The waits are the time some of its tasks stalled: for a CPU (its own limit included, so
	// read it beside ThrottledPercent and Neighbours), for memory, for IO.
	CPUWaitSeconds    *float64 `json:"cpuWaitSeconds"`
	MemoryWaitSeconds *float64 `json:"memoryWaitSeconds"`
	IOWaitSeconds     *float64 `json:"ioWaitSeconds"`
	MemoryPeakBytes   *int64   `json:"memoryPeakBytes"`
	MemoryLimitBytes  *int64   `json:"memoryLimitBytes"`
	// Neighbours is the most other executions on the agent at any moment of the command.
	Neighbours *int64 `json:"neighbours"`
}

// HousekeepingItem is a requested housekeeping pass (design B75): the job that runs it.
type HousekeepingItem struct {
	JobID uuid.UUID `json:"jobId"`
}

// Stage names one timed stretch of a run (design B8), named by the step that ends it.
type Stage string

// The stages of a run, in the order a run passes them; verdict spans them all, from the request
// to the verdict.
const (
	StageRequest   Stage = "request"
	StagePush      Stage = "push"
	StageIntake    Stage = "intake"
	StageQueue     Stage = "queue"
	StageSlot      Stage = "slot"
	StageCheckout  Stage = "checkout"
	StagePrepare   Stage = "prepare"
	StageImage     Stage = "image"
	StageNetwork   Stage = "network"
	StageContainer Stage = "container"
	StageEvents    Stage = "events"
	StageStart     Stage = "start"
	StageLaunch    Stage = "launch"
	StageCommand   Stage = "command"
	StageRemove    Stage = "remove"
	// an agent's run (B99): to the assignment's commit, to the agent's receipt of its assign, to
	// the leader's receipt of its verdict
	StageAssign  Stage = "assign"
	StageDeliver Stage = "deliver"
	// the agent's own stages between deliver and report, as it measured them (B99)
	StageFetch    Stage = "fetch"
	StageClaim    Stage = "claim"
	StageFixtures Stage = "fixtures"
	StageApply    Stage = "apply"
	StageHandoff  Stage = "handoff"
	StageCollect  Stage = "collect"
	StageReport   Stage = "report"
	StageRecord   Stage = "record"
	StageVerdict  Stage = "verdict"
)

// Stages are every stage, in the order a run passes them.
func Stages() []Stage {
	return []Stage{
		StageRequest, StagePush, StageIntake, StageQueue, StageSlot, StageCheckout, StagePrepare, StageImage, StageNetwork,
		StageContainer, StageEvents, StageStart, StageLaunch, StageCommand, StageRemove, StageAssign, StageDeliver, StageFetch,
		StageClaim, StageFixtures, StageApply, StageHandoff, StageCollect, StageReport, StageRecord, StageVerdict,
	}
}

// RunStages are the boundaries a run passed between its states, null for one it did not reach:
// its push (with the request's bytes and the pack's objects), its slot, its checkout (with the
// files and bytes written), the steps of its sandbox's creation (prepared, image ready, network,
// container, its creation seen on the runtime's events), its command, the sandbox's removal, and
// its log's size.
type RunStages struct {
	PushBeganAt        *time.Time `json:"pushBeganAt"`
	PushReceivedAt     *time.Time `json:"pushReceivedAt"`
	PackBytes          *int64     `json:"packBytes"`
	PackObjects        *int64     `json:"packObjects"`
	SlotGrantedAt      *time.Time `json:"slotGrantedAt"`
	CheckoutBeganAt    *time.Time `json:"checkoutBeganAt"`
	CheckoutEndedAt    *time.Time `json:"checkoutEndedAt"`
	CheckoutFiles      *int64     `json:"checkoutFiles"`
	CheckoutBytes      *int64     `json:"checkoutBytes"`
	SandboxPreparedAt  *time.Time `json:"sandboxPreparedAt"`
	ImageReadyAt       *time.Time `json:"imageReadyAt"`
	NetworkCreatedAt   *time.Time `json:"networkCreatedAt"`
	ContainerCreatedAt *time.Time `json:"containerCreatedAt"`
	SandboxCreatedAt   *time.Time `json:"sandboxCreatedAt"`
	CommandStartedAt   *time.Time `json:"commandStartedAt"`
	CommandEndedAt     *time.Time `json:"commandEndedAt"`
	SandboxRemovedAt   *time.Time `json:"sandboxRemovedAt"`
	LogBytes           *int64     `json:"logBytes"`
	DeliveredAt        *time.Time `json:"deliveredAt"` // an agent's run: its agent received the assign (B99)
	ReportedAt         *time.Time `json:"reportedAt"`  // an agent's run: the leader received its verdict (B99)
}

// StageDuration is how long a run spent in one stage, in milliseconds.
type StageDuration struct {
	Stage        Stage `json:"stage"`
	Milliseconds int64 `json:"milliseconds"`
}

// RunFiguresItem are the figures of the Live page (design B43), of one project or of every
// project: the runs open now, today's finished runs by verdict, the median and 90th percentile of
// their time from request to verdict, the median queue wait of the runs that got their slot in the
// last hour, the seconds answered runs saved today and the slots. Today is day in timeZone.
type RunFiguresItem struct {
	ID                          string `json:"id"` // the scope: a project's name, or "all"
	Waiting                     int    `json:"waiting"`
	Queued                      int    `json:"queued"`
	Running                     int    `json:"running"`
	Green                       int    `json:"green"`
	Red                         int    `json:"red"`
	Errored                     int    `json:"errored"`
	TimeToVerdictMedianMs       *int64 `json:"timeToVerdictMedianMs"`
	TimeToVerdictPercentile90Ms *int64 `json:"timeToVerdictPercentile90Ms"`
	QueueWaitMedianMs           *int64 `json:"queueWaitMedianMs"`
	SavedSeconds                int64  `json:"savedSeconds"`
	SlotsInUse                  int    `json:"slotsInUse"`
	SlotsTotal                  int    `json:"slotsTotal"`
	Day                         string `json:"day"`
	TimeZone                    string `json:"timeZone"`
	// Rebuilding says the server is rebuilding the figures from the record (at its start, after a
	// lost connection to it): they may lag the runs until the next push says false.
	Rebuilding bool `json:"rebuilding"`
	// Truncated says a sample set of the durations reached the server's capacity today: the counts
	// stay exact, the medians and percentiles leave out the runs past it.
	Truncated bool `json:"truncated"`
}

// RunFiguresParameters narrow the figures to one project.
type RunFiguresParameters struct {
	Project *string `query:"project"`
}

// InsightsParameters narrow the Insights read to one project and to the last weeks, the current
// week counted, 1 to 26, 8 unless given.
type InsightsParameters struct {
	Project *string `query:"project"`
	Weeks   *int    `query:"weeks" validate:"omitempty,min=1,max=26"`
}

// InsightsItem is the Insights page's read (design B118): one scope's rollups of every day of the
// last weeks in the server's timeZone (a day without runs empty, today last) and of every week,
// Monday to Sunday, which adds up the counts and sums of its days and carries no percentile.
type InsightsItem struct {
	ID       string          `json:"id"` // the scope: a project's name, or "all"
	TimeZone string          `json:"timeZone"`
	Days     []InsightsTotal `json:"days"`
	Weeks    []InsightsTotal `json:"weeks"`
}

// InsightsTotal is what the fact records of one day or week of a scope add up to (B118): the runs
// that ended by verdict, how many were replayed and the seconds that saved (B74); the time from
// request to verdict (a day's median and 90th percentile, by the nearest rank, of every run); the
// time in each stage of the executed runs only (a replayed run executed nothing, B8); and the fix
// loops that ended (count, seconds, a day's median) and those abandoned.
type InsightsTotal struct {
	Day                         string       `json:"day"` // YYYY-MM-DD, the day or the week's Monday
	Runs                        int          `json:"runs"`
	Green                       int          `json:"green"`
	Red                         int          `json:"red"`
	Errored                     int          `json:"errored"`
	Replayed                    int          `json:"replayed"`
	SavedSeconds                int64        `json:"savedSeconds"`
	TimeToVerdictMedianMs       *int64       `json:"timeToVerdictMedianMs"`
	TimeToVerdictPercentile90Ms *int64       `json:"timeToVerdictPercentile90Ms"`
	Stages                      []StageTotal `json:"stages"`
	FixLoops                    int          `json:"fixLoops"`
	FixLoopSeconds              int64        `json:"fixLoopSeconds"`
	FixLoopMedianSeconds        *int64       `json:"fixLoopMedianSeconds"`
	AbandonedLoops              int          `json:"abandonedLoops"`
}

// StageTotal is the time the executed runs of a day or week spent in one stage, and how many runs
// ended it.
type StageTotal struct {
	Stage        Stage `json:"stage"`
	Milliseconds int64 `json:"milliseconds"`
	Runs         int   `json:"runs"`
}

// RequestRunRequest requests a run of a project's recipe; ref is a commit on the project's
// origin, which queues the run at once (design B11). Fresh executes the run even when the record
// could answer it (design B74). RequestID is the client's id of this request, made once per
// request and sent again with each retry: a repeat with the same key, project and request id
// answers the run the first one created, with a new push token while it waits for its push
// (design B131). Line names where the caller works, 64 hex digits (design B127): once queued, the
// run replaces the older runs of the same key, project, recipe and line that have not started.
type RequestRunRequest struct {
	Project   string     `json:"project" validate:"required"`
	Recipe    string     `json:"recipe" validate:"required"`
	Ref       *string    `json:"ref,omitempty"`
	Fresh     *bool      `json:"fresh,omitempty"`
	First     *bool      `json:"first,omitempty"`
	Last      *bool      `json:"last,omitempty"`
	RequestID *uuid.UUID `json:"requestId,omitempty"`
	Line      *string    `json:"line,omitempty"`
}

// RequestedRunItem is a run just requested: the run, the ref its snapshot is pushed to and,
// for a run that waits for its push, the push token, shown this once (design B10).
type RequestedRunItem struct {
	ID        uuid.UUID `json:"id"`
	Run       RunItem   `json:"run"`
	RefName   string    `json:"refName"`
	PushToken *string   `json:"pushToken"`
}

// RunParameters name one run.
type RunParameters struct {
	ID uuid.UUID `path:"id"`
}

// KeyItem is an API key without its secret.
type KeyItem struct {
	ID        uuid.UUID  `json:"id"`
	Name      string     `json:"name"`
	Role      Role       `json:"role"`
	CreatedBy *uuid.UUID `json:"createdBy"`
	CreatedAt time.Time  `json:"createdAt"`
	RevokedAt *time.Time `json:"revokedAt"`
	// CacheWriter says the key's green runs write the overlay caches' next generation (design B94).
	CacheWriter bool `json:"cacheWriter"`
	// SingleSignOn says the key is the row of a person who signs in at the identity provider and
	// holds no API key (design B159).
	SingleSignOn bool `json:"singleSignOn"`
	// Projects are the only projects an agent key may take work of (design B175), empty for every
	// project.
	Projects []string `json:"projects"`
}

// SetKeyCacheWriterRequest sets whether a key's green runs write the overlay caches (design B94).
type SetKeyCacheWriterRequest struct {
	CacheWriter bool `json:"cacheWriter"`
}

// MovedItem is why a run left its first agent: the agent's key and name, and its reason.
type MovedItem struct {
	AgentID   uuid.UUID `json:"agentId"`
	AgentName string    `json:"agentName"`
	Reason    string    `json:"reason"`
}

// SetKeyProjectsRequest binds an agent key to projects (design B175). Exactly one of the two
// fields is given, so that a field left out never widens a key.
type SetKeyProjectsRequest struct {
	Projects     []string `json:"projects,omitzero"`
	EveryProject bool     `json:"everyProject,omitempty"`
}

// AgentItem is an agent as the record knows it (design B82): its key, the session and version
// of its process, the limits and slots its hello declared, the generation of its current
// connection and when that connected and, once it ended, disconnected.
type AgentItem struct {
	ID             uuid.UUID  `json:"id"` // the agent's key
	Name           string     `json:"name"`
	Session        uuid.UUID  `json:"session"`
	Version        string     `json:"version"`
	Runtime        string     `json:"runtime"` // docker or kubernetes (B150); empty while unknown
	CPUs           float64    `json:"cpus"`
	MemoryBytes    int64      `json:"memoryBytes"`
	Processes      int        `json:"processes"`
	Capacity       int        `json:"capacity"`
	Generation     int64      `json:"generation"`
	ConnectedAt    time.Time  `json:"connectedAt"`
	DisconnectedAt *time.Time `json:"disconnectedAt"`
	ForgottenAt    *time.Time `json:"forgottenAt"` // when an admin declared it gone (B85)
	Pulling        []string   `json:"pulling"`     // the images it pulls or is to pull (B145)
	NoRoom         bool       `json:"noRoom"`      // it offers no slot: too little free space
	// Unprepared says why it holds its slots back after sandboxes it could not prepare, empty
	// while it does not.
	Unprepared string `json:"unprepared"`
	// Projects are the only projects the agent takes work of (B158), empty for every project;
	// UnknownProjects those among them no project has the name of.
	Projects        []string `json:"projects"`
	UnknownProjects []string `json:"unknownProjects"`
	// KeyProjects are the only projects the agent's key may take work of (design B175), empty for
	// every project; the agent takes those of them that Projects allows.
	KeyProjects []string `json:"keyProjects"`
}

// AgentParameters name one agent by its key.
type AgentParameters struct {
	ID uuid.UUID `path:"id"`
}

// CreateKeyRequest issues an API key.
type CreateKeyRequest struct {
	// ID is the key's id, chosen by the caller (a UUIDv7, design D18 of livewire), so a caller
	// whose answer was lost knows which key it made: the answer carries the secret only once
	// (D91), and its repeat is a 409 not_replayable without it. Without one the server picks it.
	ID   *uuid.UUID `json:"id,omitempty"`
	Name string     `json:"name" validate:"required"`
	Role Role       `json:"role" validate:"required,oneof=admin member agent"`
	// Projects binds an agent key to these projects only (design B175), 1 to 100 names of projects
	// that exist; left out, the key takes every project.
	Projects []string `json:"projects,omitzero"`
}

// IssuedKeyItem is a key just issued; Key is shown this once.
type IssuedKeyItem struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Role      Role      `json:"role"`
	Key       string    `json:"key"`
	CreatedAt time.Time `json:"createdAt"`
}

// KeyParameters name one API key.
type KeyParameters struct {
	ID uuid.UUID `path:"id"`
}
