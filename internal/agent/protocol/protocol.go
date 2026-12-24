// Package protocol is the agent socket's wire format (design B82): the subprotocol, the close
// codes and the text frames, one JSON object each with a type. The server's hub and the agent
// (W8e) share it. Binary frames carry log bytes (B89).
package protocol

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// Subprotocol is the WebSocket subprotocol of version 4 (B130, B136, B140, B145, B153): version
// 3 added `shard` to `assign`, which an agent of version 2 would drop and run a shard without
// knowing it; version 4 adds `outputs` and `inputs`, which an agent of version 3 would drop and
// end a part green whose files nothing kept, `pulls` in `pool` (B145) and the drain's `draining`
// and `drained` (B153). Another version is refused with CloseVersion; nothing is negotiated.
const Subprotocol = "builder-agent.4"

// Route is the path of the agents' socket on the server (B82), which the agent dials.
const Route = "/api/v1/agents/socket"

// The close codes of the agent socket (B82); a malformed frame closes with 1007
// (websocket.CloseInvalidFramePayloadData).
const (
	CloseReplaced     = 4000 // a newer hello of the agent took over its connection
	CloseUnauthorized = 4401 // not an active agent key, or its key was revoked
	CloseNoHello      = 4408 // no hello within HelloTimeout
	CloseVersion      = 4409 // another protocol version
	// CloseServerExecutes is a server that executes the runs itself (EXECUTION=server, W8g): it takes
	// no agent until its host switches (docs/deployment.md, "Switching to agents").
	CloseServerExecutes = 4410
	CloseNotLeader      = 4503 // the server does not lead its installation now
	CloseTryAgain       = 1013 // the server could not check the agent's key: dial again
)

// The frame types of version 2 this package decodes.
const (
	TypeHello    = "hello"
	TypeWelcome  = "welcome"
	TypeCapacity = "capacity"
	TypeAssign   = "assign"
	TypeAccepted = "accepted"
	TypeStarted  = "started"
	TypeFinished = "finished"
	TypeReleased = "released"
	TypeSettled  = "settled"
	// TypeDrained is the leader's answer to a draining agent: no assignment comes any more (B153).
	TypeDrained = "drained"
	TypeResend  = "resend"
	TypeLogEnd  = "logEnd"
	// TypeUnitResults carries a unit run's assignment's results (B123), just before its finished.
	TypeUnitResults = "unitResults"
	// TypePoolTargets, TypePool and TypeStale are the pool's (B83, B91): the leader's targets, the
	// agent's report of their digests, and an assignment refused for a digest that moved.
	TypePoolTargets = "poolTargets"
	TypePool        = "pool"
	TypeStale       = "stale"
)

// ErrMalformed is a text frame that is not a JSON object with a type, or a known frame whose
// fields break its rules: the connection closes with 1007.
var ErrMalformed = errors.New("a malformed frame")

// maximumVersionLength bounds the agent's version string, as the record does.
const maximumVersionLength = 100

// TypeOf answers the type of a text frame, or ErrMalformed: not UTF-8, not a JSON object, no
// type.
func TypeOf(frame []byte) (string, error) {
	var envelope struct {
		Type *string `json:"type"`
	}
	if !utf8.Valid(frame) || !json.Valid(frame) || bytes.TrimSpace(frame)[0] != '{' {
		return "", ErrMalformed
	}
	if err := json.Unmarshal(frame, &envelope); err != nil || envelope.Type == nil || *envelope.Type == "" {
		return "", ErrMalformed
	}
	return *envelope.Type, nil
}

// Decode reads a text frame of the given type into frame and checks it.
func Decode(data []byte, frame interface{ validate() error }) error {
	// encoding/json replaces invalid UTF-8 with U+FFFD: a frame is checked before it is parsed.
	if !utf8.Valid(data) {
		return fmt.Errorf("%w: not UTF-8", ErrMalformed)
	}
	if err := json.Unmarshal(data, frame); err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if err := frame.validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	return nil
}

// DecodeFrame is Decode for a frame the caller holds as any value, such as a test's fake agent
// that reads the leader's frames: a value that is no frame of the protocol is refused, so whatever
// it reads is held to the protocol.
func DecodeFrame(data []byte, frame any) error {
	checked, ok := frame.(interface{ validate() error })
	if !ok {
		return fmt.Errorf("%w: %T is no frame of the protocol", ErrMalformed, frame)
	}
	return Decode(data, checked)
}

// Limits are an agent's sandbox limits.
type Limits struct {
	CPUs      float64 `json:"cpus"`
	Memory    int64   `json:"memory"`
	Processes int     `json:"processes"`
	// Tmpfs is the bytes of every sandbox's tmpfs at /tmp, 0 for none (B90): part of the agent's
	// runs' execution policy (B74, B83).
	Tmpfs int64 `json:"tmpfs"`
}

// Capacity is an agent's slots: Runs in all, Free of them free (B84).
type Capacity struct {
	Runs int `json:"runs"`
	Free int `json:"free"`
	// Draining says that the agent drains (B153): it asks for `drained`.
	Draining bool `json:"draining,omitempty"`
	// NoRoom says that the agent takes no new run for lack of disk space.
	NoRoom bool `json:"noRoom,omitempty"`
	// Unprepared says why the agent holds back its slots after sandboxes it could not prepare,
	// empty while it does not.
	Unprepared string `json:"unprepared,omitempty"`
}

// AssignmentFence names one assignment of a run: the run and its fence (B83).
type AssignmentFence struct {
	Assignment uuid.UUID `json:"assignment"`
	Fence      int64     `json:"fence"`
}

// Architecture is an agent's Go architecture (B130): GoArch, amd64 or arm64, and the level the
// unit runs' binaries are built for, GoAMD64 (v1 to v4) on amd64 or GoARM64 (v8.0 to v9.5, with
// ",lse" or ",crypto") on arm64.
type Architecture struct {
	GoArch  string `json:"goarch"`
	GoAMD64 string `json:"goamd64,omitempty"`
	GoARM64 string `json:"goarm64,omitempty"`
}

// The levels Go accepts in GOAMD64 and GOARM64.
var (
	goamd64Level = model.GoAMD64Level
	goarm64Level = model.GoARM64Level
)

// CheckArchitecture refuses an architecture other than amd64 or arm64, or a level Go does not
// accept for it. A function, not a method: Hello embeds Architecture and would take a method up.
func CheckArchitecture(architecture Architecture) error {
	switch architecture.GoArch {
	case "amd64":
		if !goamd64Level.MatchString(architecture.GoAMD64) || architecture.GoARM64 != "" {
			return fmt.Errorf("goarch amd64: goamd64 v1 to v4 and no goarm64, not %q and %q", architecture.GoAMD64, architecture.GoARM64)
		}
	case "arm64":
		if !goarm64Level.MatchString(architecture.GoARM64) || architecture.GoAMD64 != "" {
			return fmt.Errorf("goarch arm64: goarm64 v8.0 to v9.5 and no goamd64, not %q and %q", architecture.GoARM64, architecture.GoAMD64)
		}
	default:
		return fmt.Errorf("goarch %q: amd64 or arm64", architecture.GoArch)
	}
	return nil
}

// RuntimeName is the runtime a hello names (B150). A hello that names none leaves the field out:
// null and "" are malformed, not read as absent.
type RuntimeName string

// UnmarshalJSON implements json.Unmarshaler.
func (r *RuntimeName) UnmarshalJSON(data []byte) error {
	var name string
	if err := json.Unmarshal(data, &name); err != nil {
		return fmt.Errorf("runtime: %w", err)
	}
	if name == "" {
		return errors.New("runtime: a name, or the field left out")
	}
	*r = RuntimeName(name)
	return nil
}

// Hello is the agent's first frame (B82, B130): its process's session and version, its
// architecture, its sandboxes' runtime (B150; absent for Docker), its limits and slots (none free yet), the runs whose slots it occupies, the
// assignments it holds an outcome or a running sandbox of and the ones it stopped for a lost
// leader.
type Hello struct {
	Type    string    `json:"type"`
	Session uuid.UUID `json:"session"`
	Version string    `json:"version"`
	Architecture
	Runtime   RuntimeName       `json:"runtime,omitempty"`
	Limits    Limits            `json:"limits"`
	Capacity  Capacity          `json:"capacity"`
	Occupied  []uuid.UUID       `json:"occupied"`
	Holding   []json.RawMessage `json:"holding"`
	Abandoned []AssignmentFence `json:"abandoned"`
	// Projects are the only projects the agent takes work of (B158); absent for every project.
	Projects model.AgentProjects `json:"projects,omitempty"`
	// Capabilities are what the agent can do beyond the protocol's version; a server ignores one
	// it does not know.
	Capabilities []string `json:"capabilities,omitempty"`
}

// CapabilityPartFiles says that the agent gives a sandbox the files of `assign.inputs` (B168). An
// agent from before drops them without a word, so no part that needs another goes to one.
const CapabilityPartFiles = "part_files"

// Held is an entry of a hello's holding list (B86): a run with its fence and, when the agent kept
// its outcome, the outcome and the digest of the image it ran.
type Held struct {
	Assignment  uuid.UUID         `json:"assignment"`
	Fence       int64             `json:"fence"`
	Outcome     *Outcome          `json:"outcome"`
	Digest      string            `json:"digest"`
	LogBytes    int64             `json:"logBytes"`
	Stages      json.RawMessage   `json:"stages"`
	Load        json.RawMessage   `json:"load,omitempty"`
	UnitResults *ResultsReference `json:"unitResults,omitempty"`
	Unprepared  *model.Unprepared `json:"unprepared,omitempty"`
}

// HeldAssignments are the entries of the hello's holding list (B86).
func (h *Hello) HeldAssignments() []Held {
	runs := make([]Held, 0, len(h.Holding))
	for _, held := range h.Holding {
		var entry Held
		if json.Unmarshal(held, &entry) == nil && entry.Assignment != uuid.Nil {
			runs = append(runs, entry)
		}
	}
	return runs
}

func (h *Hello) validate() error {
	switch {
	case h.Type != TypeHello:
		return fmt.Errorf("type %q, not %q", h.Type, TypeHello)
	case h.Session == uuid.Nil:
		return errors.New("no session")
	case h.Version == "" || len(h.Version) > maximumVersionLength || !utf8.ValidString(h.Version) || strings.IndexFunc(h.Version, unicode.IsControl) >= 0:
		return errors.New("version: 1 to 100 bytes of UTF-8 without control characters")
	case h.Runtime != "" && !slices.Contains(model.AgentRuntimes, string(h.Runtime)):
		return fmt.Errorf("runtime %q: one of %q", h.Runtime, model.AgentRuntimes)
	case h.Projects.Check() != nil:
		return fmt.Errorf("projects: %w", h.Projects.Check())
	case h.Limits.CPUs <= 0 || h.Limits.Memory <= 0 || h.Limits.Processes <= 0 || h.Limits.Tmpfs < 0:
		return errors.New("limits: cpus, memory and processes above 0, tmpfs not below 0")
	case h.Capacity.Runs < 0:
		return errors.New("capacity.runs below 0")
	case h.Capacity.Free != 0:
		return errors.New("capacity.free is 0 in a hello: the leader learns the free slots from capacity")
	}
	if err := CheckArchitecture(h.Architecture); err != nil {
		return err
	}
	for _, raw := range h.Holding {
		var held Held
		switch err := json.Unmarshal(raw, &held); {
		case err != nil:
			return fmt.Errorf("holding: %w", err)
		case held.Assignment == uuid.Nil || held.Fence <= 0:
			return errors.New("holding: each entry names an assignment and its fence")
		case held.LogBytes < 0 || held.LogBytes > MaximumLogBytes:
			return fmt.Errorf("holding: assignment %s's logBytes outside 0 to %d", held.Assignment, MaximumLogBytes)
		}
		if err := held.Outcome.check(); err != nil {
			return fmt.Errorf("holding: %w", err)
		}
		if err := held.UnitResults.check(); err != nil {
			return fmt.Errorf("holding: %w", err)
		}
	}
	return nil
}

// The bounds of a grace and a fence (B85): a fence the leader names is at least
// FenceMarginSeconds shorter than its grace, and that grace is at most
// MaximumStandbyGraceSeconds. The margin holds the largest fence of 570 s on an agent's clock
// that is FenceDriftPerMille slow, 570/0.995 s and so 2.86 s late, the 21 s its kill takes and
// FenceNetworkSeconds for the network.
const (
	MaximumStandbyGraceSeconds = 600
	FenceMarginSeconds         = 30
	FenceDriftPerMille         = 5
	FenceNetworkSeconds        = 6
)

// FenceBound is welcome's fenceSeconds: left out for none, so one that is there is not 0.
type FenceBound int

// UnmarshalJSON refuses an explicit 0; validate judges every other value.
func (f *FenceBound) UnmarshalJSON(data []byte) error {
	var seconds int
	if err := json.Unmarshal(data, &seconds); err != nil {
		return err
	}
	if seconds == 0 {
		return errors.New("a fence of 0 s: the field is left out for none")
	}
	*f = FenceBound(seconds)
	return nil
}

// Welcome is the leader's answer to a hello (B82): its epoch, the connection's generation, the
// grace of B85 and the agent's running runs to deliver again (B83, B86).
type Welcome struct {
	Type         string `json:"type"`
	Epoch        int64  `json:"epoch"`
	Generation   int64  `json:"generation"`
	GraceSeconds int    `json:"graceSeconds"`
	// FenceSeconds is the agent's self-fence's bound under this leader (B85), which also makes it
	// dial at least every 5 s; 0, the field left out: the agent's own 45 s, as of a leader without
	// standbys or one older than the field.
	FenceSeconds FenceBound `json:"fenceSeconds,omitempty"`
	Assignments  []Assign   `json:"assignments"`
	// PoolTargets are the leader's targets of the pool at the connection's start, of the generation
	// PoolGeneration (B91); a later change comes as a poolTargets frame.
	PoolTargets    []PoolTarget `json:"poolTargets"`
	PoolGeneration int64        `json:"poolGeneration"`
	// WorkspaceBounds are the leader's configured bounds of a workspace (B71, B82): the agent's
	// writer refuses a tree past them (B92), and checks out nothing before a welcome named them.
	// Nil is a leader older than the bounds: its welcome is taken, its runs refused at their
	// checkout. Version 2 of the protocol makes them required.
	WorkspaceBounds *WorkspaceBounds `json:"workspaceBounds,omitempty"`
}

// PoolTarget is one project of the pool (B91): its image, how many ready sandboxes the agent keeps
// (0 until W9b: the agent reports the image's digest only), its fixtures and its base, none yet.
type PoolTarget struct {
	Project        uuid.UUID         `json:"project"`
	ProjectName    string            `json:"projectName"`
	Image          string            `json:"image"`
	ReadySandboxes int               `json:"readySandboxes"`
	Fixtures       []json.RawMessage `json:"fixtures"`
	Base           *PoolBase         `json:"base"`
}

// PoolBase is a target's base: the commit and tree the ready sandboxes are prepared at (B91).
type PoolBase struct {
	Commit string `json:"commit"`
	Tree   string `json:"tree"`
}

// PoolTargets is the leader's frame of the pool's targets on every change (B91): a project's
// update, a new base; Generation grows with each.
type PoolTargets struct {
	Type       string       `json:"type"`
	Generation int64        `json:"generation"`
	Targets    []PoolTarget `json:"targets"`
}

func (p *PoolTargets) validate() error {
	if p.Type != TypePoolTargets || p.Generation <= 0 {
		return errors.New("poolTargets: a generation")
	}
	return checkTargets(p.Targets)
}

// checkTargets refuses a target without its project or image, or with a negative count.
func checkTargets(targets []PoolTarget) error {
	for _, target := range targets {
		if target.Project == uuid.Nil || target.Image == "" || target.ReadySandboxes < 0 {
			return errors.New("poolTargets: each target names its project and image")
		}
	}
	return nil
}

// Pool is the agent's report of its pool on every change (B91): the newest generation of targets
// it applied and, per project, the digest it read for each image reference, its ready sandboxes
// and those preparing (none until W9b).
type Pool struct {
	Type       string        `json:"type"`
	Generation int64         `json:"generation"`
	Projects   []PoolProject `json:"projects"`
	// Pulls are the targets' images the runtime lacks and where their pulls stand.
	Pulls []PoolPull `json:"pulls,omitempty"`
}

// PoolProject is a project of a pool report.
type PoolProject struct {
	Project   uuid.UUID         `json:"project"`
	Digests   map[string]string `json:"digests"`
	Ready     int               `json:"ready"`
	Preparing int               `json:"preparing"`
}

func (p *Pool) validate() error {
	if p.Type != TypePool || p.Generation < 0 {
		return errors.New("pool: a generation")
	}
	if err := checkPulls(p.Pulls); err != nil {
		return err
	}
	for _, project := range p.Projects {
		if project.Project == uuid.Nil || project.Ready < 0 || project.Preparing < 0 {
			return errors.New("pool: each project names itself, its counts not negative")
		}
		for reference, digest := range project.Digests {
			if reference == "" || !imageDigest.MatchString(digest) {
				return fmt.Errorf("pool: the digest of %q is no image id (sha256:<64 hex>)", reference)
			}
		}
	}
	return nil
}

// Stale is an agent's refusal of an assignment whose manifest names a digest the agent's runtime
// no longer holds for its reference (B83): it ran nothing, and Digests are the ones it read.
type Stale struct {
	Type       string            `json:"type"`
	Assignment uuid.UUID         `json:"assignment"`
	Fence      int64             `json:"fence"`
	Digests    map[string]string `json:"digests"`
}

func (s *Stale) validate() error {
	if s.Type != TypeStale || s.Assignment == uuid.Nil || s.Fence <= 0 || len(s.Digests) == 0 {
		return errors.New("stale: an assignment, its fence and the digests it read")
	}
	for reference, digest := range s.Digests {
		if reference == "" || !imageDigest.MatchString(digest) {
			return fmt.Errorf("stale: the digest of %q is no image id (sha256:<64 hex>)", reference)
		}
	}
	return nil
}

// imageDigest is an image's id as the runtime reads it.
var imageDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// IsImageDigest says whether digest is an image's id as pool and stale carry it (B83, B91): a
// frame with another is malformed.
func IsImageDigest(digest string) bool { return imageDigest.MatchString(digest) }

// WorkspaceBounds are B71's bounds of a workspace: its files and its bytes.
type WorkspaceBounds struct {
	MaximumFiles int64 `json:"maximumFiles"`
	MaximumBytes int64 `json:"maximumBytes"`
}

func (w *Welcome) validate() error {
	switch {
	case w.Type != TypeWelcome:
		return fmt.Errorf("type %q, not %q", w.Type, TypeWelcome)
	case w.Generation <= 0:
		return errors.New("generation 0")
	// The grace's own bounds come before the subtraction, which a grace far below 0 overflows.
	case w.FenceSeconds < 0 || w.FenceSeconds > 0 &&
		(w.GraceSeconds <= FenceMarginSeconds || w.GraceSeconds > MaximumStandbyGraceSeconds || int(w.FenceSeconds) > w.GraceSeconds-FenceMarginSeconds):
		return fmt.Errorf("a fence of %d s under a grace of %d s", w.FenceSeconds, w.GraceSeconds)
	case w.WorkspaceBounds != nil && (w.WorkspaceBounds.MaximumFiles <= 0 || w.WorkspaceBounds.MaximumBytes <= 0):
		return errors.New("workspace bounds that are not positive")
	case w.PoolGeneration < 0:
		return errors.New("a pool generation below 0")
	}
	for index := range w.Assignments { // a redelivery is held to every rule of a live assign
		if err := w.Assignments[index].validate(); err != nil {
			return fmt.Errorf("welcome: assignment %d: %w", index, err)
		}
	}
	return checkTargets(w.PoolTargets)
}

// CapacityReport is an agent's slots (B84): Free of Runs free when it counted, SeenSeq the
// highest assign sequence of the connection it had processed then, and the runs whose slots it
// occupies.
type CapacityReport struct {
	Type     string      `json:"type"`
	Runs     int         `json:"runs"`
	Free     int         `json:"free"`
	SeenSeq  int64       `json:"seenSeq"`
	Occupied []uuid.UUID `json:"occupied"`
	// Draining says that the agent drains (B153): it asks for `drained`.
	Draining bool `json:"draining,omitempty"`
	// NoRoom says that the agent takes no new run for lack of disk space; its slots count none
	// free meanwhile.
	NoRoom bool `json:"noRoom,omitempty"`
	// Unprepared says why the agent holds back its slots after sandboxes it could not prepare,
	// empty while it does not: it counts none free then, or one to try with.
	Unprepared string `json:"unprepared,omitempty"`
}

func (c *CapacityReport) validate() error {
	switch {
	case c.Type != TypeCapacity:
		return fmt.Errorf("type %q, not %q", c.Type, TypeCapacity)
	case c.Runs < 0 || c.Free < 0 || c.Free > c.Runs:
		return errors.New("capacity: 0 <= free <= runs")
	case c.SeenSeq < 0:
		return errors.New("seenSeq below 0")
	}
	return nil
}

// Assign gives an agent an assignment (B83, B123): its fence, the sequence of the connection's
// assignments (0 in welcome), its kind and what it runs, and the bytes of its log the leader has.
// A command is an M3 run's whole recipe, its id the run's (B130); a build is a unit run's build,
// whose job is `builder units build` with Build's plan (B120); a unit is one package's test binary
// of a build, with Unit's binary, directory and flags (B123). Kind is required: version 2 has no
// default, so an assignment is never run as a kind it was not sent as. Run is the assignment's run,
// the job's BUILDER_RUN_ID: required for a build and a unit, the assignment itself for a command.
type Assign struct {
	Type       string    `json:"type"`
	Assignment uuid.UUID `json:"assignment"`
	Fence      int64     `json:"fence"`
	Seq        int64     `json:"seq"`
	Kind       string    `json:"kind"`
	Run        uuid.UUID `json:"run"`
	Project    uuid.UUID `json:"project"`
	// ProjectName is the project's name, which a restricted agent checks (B158).
	ProjectName string            `json:"projectName"`
	Commit      string            `json:"commit"`
	Tree        string            `json:"tree"`
	Image       string            `json:"image"`
	Command     []string          `json:"command"`
	Shard       *model.Shard      `json:"shard,omitempty"`   // a shard of a split run's part (B135)
	Outputs     []string          `json:"outputs,omitempty"` // the files a part declares (B140)
	Inputs      []model.PartInput `json:"inputs,omitempty"`  // the closing part's files (B140)
	Build       *BuildAssignment  `json:"build,omitempty"`
	Unit        *UnitAssignment   `json:"unit,omitempty"`
	Timeout     int64             `json:"timeout"` // seconds
	Manifest    []ManifestImage   `json:"manifest"`
	Fixtures    []json.RawMessage `json:"fixtures"`
	LogBytes    int64             `json:"logBytes"`
	// AssignedSeconds is how long ago the record gave the run or unit to the agent, when the
	// assign is sent: what ends the leader's patience counts from then, also after a welcome
	// sends the assign again. 0 and absent: now.
	AssignedSeconds int64 `json:"assignedSeconds,omitempty"`
}

// The kinds of an assignment (B123, B130).
const (
	KindCommand = "command"
	KindBuild   = "build"
	KindUnit    = "unit"
)

// BuildAssignment is a build's payload (B120): the plan its job reads as inputs/plan.json, and the
// Go environment its job frame carries, the one the run's fingerprint holds (B74, B130), on the
// wire as its variables (model.GoEnvironment's JSON).
type BuildAssignment struct {
	Plan        units.Plan          `json:"plan"`
	Environment model.GoEnvironment `json:"environment"`
}

// UnitAssignment is a unit's payload (B123): the build that compiled its binary, the binary's index
// among the build's outputs and the sha256 the build's agent took of it, the package's directory
// below /workspace where it runs, the recipe's run flags (-shuffle=on, -short; -race is the
// build's), its timeout and the frozen Go environment, the build's.
type UnitAssignment struct {
	Build          uuid.UUID           `json:"build"`
	Binary         UnitBinary          `json:"binary"`
	Directory      string              `json:"directory"`
	Flags          []string            `json:"flags"`
	TimeoutSeconds int64               `json:"timeoutSeconds"`
	Environment    model.GoEnvironment `json:"environment"`
}

// UnitBinary names a build's test binary: its index in the build's report and its sha256.
type UnitBinary struct {
	Index  int    `json:"index"`
	SHA256 string `json:"sha256"`
}

func (a *Assign) validate() error {
	if a.Type != TypeAssign || a.Assignment == uuid.Nil || a.Fence <= 0 {
		return errors.New("assign: an assignment and its fence")
	}
	if a.Kind != KindCommand && a.Run == uuid.Nil {
		return errors.New("assign: a build or a unit names its run")
	}
	if a.Kind != KindCommand && (len(a.Outputs) != 0 || len(a.Inputs) != 0) {
		return errors.New("assign: only a command has a part's files")
	}
	switch a.Kind {
	case KindCommand:
		if a.Run != uuid.Nil && a.Run != a.Assignment {
			return errors.New("assign: a command's run is the assignment itself")
		}
		if a.Build != nil || a.Unit != nil {
			return errors.New("assign: a command carries neither a build nor a unit")
		}
		return partFiles(a.Outputs, a.Inputs)
	case KindBuild:
		if a.Build == nil || a.Unit != nil || len(a.Command) != 0 {
			return errors.New("assign: a build carries its build, no unit and no command")
		}
		return a.Build.validate()
	case KindUnit:
		if a.Unit == nil || a.Build != nil || len(a.Command) != 0 {
			return errors.New("assign: a unit carries its unit, no build and no command")
		}
		return a.Unit.validate()
	}
	return fmt.Errorf("assign: kind %q, not %s, %s or %s", a.Kind, KindCommand, KindBuild, KindUnit)
}

// partFiles refuses outputs that are no clean patterns and inputs without a clean name and a
// SHA-256, so the agent never writes or reads outside its directories.
func partFiles(outputs []string, inputs []model.PartInput) error {
	for _, pattern := range outputs {
		if !model.ValidOutputPattern(pattern) {
			return fmt.Errorf("assign: the output %q is not a clean relative pattern", pattern)
		}
	}
	for _, input := range inputs {
		if !model.IsBlobName(input.Name) || !sha256Hex.MatchString(input.SHA256) {
			return fmt.Errorf("assign: the input %q is a clean relative path and a SHA-256 in lowercase hex", input.Name)
		}
	}
	return nil
}

func (b *BuildAssignment) validate() error {
	if err := b.Plan.Validate(); err != nil {
		return fmt.Errorf("assign: the build's plan: %w", err)
	}
	return architectureNamed(b.Environment)
}

func (u *UnitAssignment) validate() error {
	switch {
	case u.Build == uuid.Nil:
		return errors.New("assign: a unit names its build")
	case u.Binary.Index < 0 || !sha256Hex.MatchString(u.Binary.SHA256):
		return errors.New("assign: a unit's binary is an index of 0 or more and a SHA-256 in lowercase hex")
	case !units.ValidDirectory(u.Directory):
		return fmt.Errorf("assign: the unit's directory %q is not a clean path below /workspace", u.Directory)
	case u.TimeoutSeconds <= 0:
		return errors.New("assign: a unit's timeoutSeconds is above 0")
	}
	for _, flag := range u.Flags {
		if flag != model.UnitFlagShuffle && flag != model.UnitFlagShort {
			return fmt.Errorf("assign: the unit's flag %q is not %s or %s", flag, model.UnitFlagShuffle, model.UnitFlagShort)
		}
	}
	return architectureNamed(u.Environment)
}

// architectureNamed refuses a unit run's Go environment without its GOARCH: one run has one
// architecture, its build's (B130), which the agent checks against its own.
func architectureNamed(environment model.GoEnvironment) error {
	if environment.GoArch == "" {
		return errors.New("assign: a unit run's Go environment names its GOARCH")
	}
	return nil
}

// ManifestImage is one image of a run's manifest (B83): its reference and the digest the leader
// resolved, empty while no pool report named one (the agent's current digest then).
type ManifestImage struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest"`
}

// AssignmentEvent is a frame of an agent about one assignment: accepted, started (B87).
type AssignmentEvent struct {
	Type       string    `json:"type"`
	Assignment uuid.UUID `json:"assignment"`
	Fence      int64     `json:"fence"`
	Sandbox    string    `json:"sandbox,omitempty"` // accepted: ready or cold
	At         time.Time `json:"at"`
}

func (e *AssignmentEvent) validate() error {
	// a zero at would record delivered_at 0001-01-01 and observe a launch of 0 s
	if (e.Type != TypeAccepted && e.Type != TypeStarted) || e.Assignment == uuid.Nil || e.Fence <= 0 || e.At.IsZero() {
		return errors.New("an accepted or started frame names an assignment, its fence and when it happened")
	}
	return nil
}

// Outcome is a run's verdict as an agent decided it (B63, B88).
type Outcome struct {
	Verdict  string `json:"verdict"`
	ExitCode *int   `json:"exitCode"`
	Summary  string `json:"summary"`
	// TimedOut is a red verdict by the recipe's timeout (B132); absent reads false.
	TimedOut bool `json:"timedOut,omitempty"`
}

// OutcomeOf is the frame's form of a verdict.
func OutcomeOf(outcome model.Outcome) Outcome {
	return Outcome{Verdict: string(outcome.Verdict), ExitCode: outcome.ExitCode, Summary: outcome.Summary, TimedOut: outcome.TimedOut}
}

// Model is the verdict the frame holds.
func (o Outcome) Model() model.Outcome {
	return model.Outcome{Verdict: model.Verdict(o.Verdict), ExitCode: o.ExitCode, Summary: o.Summary, TimedOut: o.TimedOut}
}

// check refuses a timeout with another verdict than red (B132): taken, the model would refuse it at
// the run's end, and the run would wait for its backstop. No outcome is no error.
func (o *Outcome) check() error {
	if o != nil && o.TimedOut && o.Verdict != string(model.VerdictRed) {
		return fmt.Errorf("outcome: timedOut with the verdict %q, only a red run times out", o.Verdict)
	}
	return nil
}

// Finished is an agent's verdict of its assignment (B86): the outcome, the digest of the image it
// ran, its log's length and its stage times.
type Finished struct {
	Type        string            `json:"type"`
	Assignment  uuid.UUID         `json:"assignment"`
	Fence       int64             `json:"fence"`
	Outcome     Outcome           `json:"outcome"`
	Digest      string            `json:"digest"`
	LogBytes    int64             `json:"logBytes"`
	Stages      json.RawMessage   `json:"stages"`
	Load        json.RawMessage   `json:"load,omitempty"`
	UnitResults *ResultsReference `json:"unitResults,omitempty"`
	// Unprepared says that the agent could not prepare the run's sandbox, so its command never
	// started; absent otherwise and from agents that do not tell.
	Unprepared *model.Unprepared `json:"unprepared,omitempty"`
}

func (f *Finished) validate() error {
	if f.Type != TypeFinished || f.Assignment == uuid.Nil || f.Fence <= 0 || f.LogBytes < 0 || f.LogBytes > MaximumLogBytes {
		return fmt.Errorf("finished: an assignment, its fence and its log's length, 0 to %d", MaximumLogBytes)
	}
	if err := f.Outcome.check(); err != nil {
		return fmt.Errorf("finished: %w", err)
	}
	return f.UnitResults.check()
}

// MaximumUnitResultsBytes bounds a unitResults frame's results (B123): a unit's input log is cut
// at 1 MiB, so its results with its outcome and the optional detail fit, as does a build's index of
// binaries; the leader's read limit holds the frame.
const MaximumUnitResultsBytes = units.MaximumResultsBytes

// ResultsReference names a unitResults frame's results by their length and SHA-256 (B123): the
// finished and the hello's holding entry carry it, so the leader takes the results it got only
// when they are the ones the agent kept.
type ResultsReference struct {
	Length int64  `json:"length"`
	SHA256 string `json:"sha256"`
}

// ReferenceOf is the reference of results, the bytes as the frame carries them.
func ReferenceOf(results []byte) ResultsReference {
	sum := sha256.Sum256(results)
	return ResultsReference{Length: int64(len(results)), SHA256: hex.EncodeToString(sum[:])}
}

// check refuses a reference no results can have; none is no error (an assignment without units).
func (r *ResultsReference) check() error {
	if r == nil {
		return nil
	}
	if r.Length <= 0 || r.Length > MaximumUnitResultsBytes || !sha256Hex.MatchString(r.SHA256) {
		return fmt.Errorf("unitResults: a length of 1 to %d and a SHA-256 in lowercase hex", MaximumUnitResultsBytes)
	}
	return nil
}

// sha256Hex is a SHA-256 as ReferenceOf writes it.
var sha256Hex = regexp.MustCompile(`^[0-9a-f]{64}$`)

// UnitResults are an assignment's results (B123), opaque to the protocol: the agent keeps them in
// its units.json and sends them just before the finished that names them.
type UnitResults struct {
	Type       string          `json:"type"`
	Assignment uuid.UUID       `json:"assignment"`
	Fence      int64           `json:"fence"`
	Results    json.RawMessage `json:"results"`
}

// NewUnitResults is the frame of an assignment's results and its reference. The results are
// written as encoding/json writes them into a frame (compact, HTML characters escaped), so the
// reference names exactly the bytes the leader decodes.
func NewUnitResults(assignment uuid.UUID, fence int64, results json.RawMessage) (UnitResults, ResultsReference, error) {
	written, err := json.Marshal(results)
	if err != nil {
		return UnitResults{}, ResultsReference{}, fmt.Errorf("%w: %w", ErrResultsNotJSON, err)
	}
	frame := UnitResults{Type: TypeUnitResults, Assignment: assignment, Fence: fence, Results: written}
	if err := frame.validate(); err != nil {
		return UnitResults{}, ResultsReference{}, err
	}
	return frame, ReferenceOf(written), nil
}

// Why results cannot travel in a unitResults frame (B123): not JSON, past MaximumUnitResultsBytes,
// or not UTF-8.
var (
	ErrResultsNotJSON  = errors.New("unitResults: results that are not JSON")
	ErrResultsTooLarge = fmt.Errorf("unitResults: results past %d bytes", MaximumUnitResultsBytes)
	ErrResultsNotUTF8  = errors.New("unitResults: results that are not UTF-8")
)

func (u *UnitResults) validate() error {
	if u.Type != TypeUnitResults || u.Assignment == uuid.Nil || u.Fence <= 0 || len(u.Results) == 0 {
		return errors.New("unitResults: an assignment, its fence and results")
	}
	if len(u.Results) > MaximumUnitResultsBytes {
		return ErrResultsTooLarge
	}
	// encoding/json passes a RawMessage's invalid UTF-8 through, which the leader's Decode refuses
	// (1007): refused here, the agent ends the assignment errored instead of resending it forever
	if !utf8.Valid(u.Results) {
		return ErrResultsNotUTF8
	}
	return nil
}

// MaximumLogBytes is the longest a run's log is (B71): its first 15 MiB, the line that says how
// much was cut and its last mebibyte. The agent's file and the leader's copy share it.
const MaximumLogBytes = 15<<20 + 1<<20 + 4096

// Released says an agent removed the sandbox of an assignment (B84): its slot is free.
type Released struct {
	Type       string          `json:"type"`
	Assignment uuid.UUID       `json:"assignment"`
	Fence      int64           `json:"fence"`
	Sandbox    string          `json:"sandbox"`
	Facts      json.RawMessage `json:"facts"`
}

func (r *Released) validate() error {
	if r.Type != TypeReleased || r.Assignment == uuid.Nil || r.Fence <= 0 {
		return errors.New("released: an assignment and its fence")
	}
	return nil
}

// Settled tells an agent that a run of its assignment ended in the record (B83): it stops an
// active pair.
type Settled struct {
	Type       string    `json:"type"`
	Assignment uuid.UUID `json:"assignment"`
	Fence      int64     `json:"fence"`
	State      string    `json:"state"`
	// Promote lets the agent build the project's next overlay generation from the pair's upper
	// layers (B94, B95): the run finished green and its requesting key holds cacheWriter.
	Promote bool `json:"promote"`
}

func (s *Settled) validate() error {
	if s.Type != TypeSettled || s.Assignment == uuid.Nil {
		return errors.New("settled: an assignment")
	}
	if s.Promote && s.State != "" && s.State != "finished" { // only a run that finished green is promoted (B94)
		return errors.New("settled: promote with a state other than finished")
	}
	return nil
}

// Resend asks the agent for a run's log from offset on: the leader's copy ends there (B89).
type Resend struct {
	Type       string    `json:"type"`
	Assignment uuid.UUID `json:"assignment"`
	Offset     int64     `json:"offset"`
}

func (r *Resend) validate() error {
	if r.Type != TypeResend || r.Assignment == uuid.Nil || r.Offset < 0 {
		return errors.New("resend: an assignment and an offset")
	}
	return nil
}

// LogEnd is the agent's word that a run's log file is closed at bytes (B89): the leader's copy is
// complete once it has them.
type LogEnd struct {
	Type       string    `json:"type"`
	Assignment uuid.UUID `json:"assignment"`
	Fence      int64     `json:"fence"`
	Bytes      int64     `json:"bytes"`
}

func (l *LogEnd) validate() error {
	if l.Type != TypeLogEnd || l.Assignment == uuid.Nil || l.Fence <= 0 || l.Bytes < 0 || l.Bytes > MaximumLogBytes {
		return errors.New("logEnd: an assignment, its fence and the log's length")
	}
	return nil
}

// LogHeader is the length of a log frame's header: 16 bytes run id, 8 bytes fence, 8 bytes
// offset, big-endian (B89).
const LogHeader = 32

// LogBytes is one binary frame of a run's log (B89): the bytes of the run's log of fence that
// begin at offset.
type LogBytes struct {
	Assignment uuid.UUID
	Fence      int64
	Offset     int64
	Data       []byte
}

// DecodeLog parses a binary frame; a frame shorter than its header, or with a fence or offset
// below its range, is ErrMalformed.
func DecodeLog(frame []byte) (LogBytes, error) {
	if len(frame) < LogHeader {
		return LogBytes{}, fmt.Errorf("%w: a log frame of %d bytes, shorter than its header", ErrMalformed, len(frame))
	}
	decoded := LogBytes{
		Fence: int64(binary.BigEndian.Uint64(frame[16:24])), Offset: int64(binary.BigEndian.Uint64(frame[24:32])), Data: frame[LogHeader:], //nolint:gosec // G115: a value above the range is refused below
	}
	copy(decoded.Assignment[:], frame[:16])
	if decoded.Assignment == uuid.Nil || decoded.Fence <= 0 || decoded.Offset < 0 {
		return LogBytes{}, fmt.Errorf("%w: a log frame needs an assignment, a fence and an offset", ErrMalformed)
	}
	return decoded, nil
}

// EncodeLog is the binary frame of log bytes.
func EncodeLog(log LogBytes) []byte {
	frame := make([]byte, LogHeader, LogHeader+len(log.Data))
	copy(frame, log.Assignment[:])
	binary.BigEndian.PutUint64(frame[16:24], uint64(log.Fence))  //nolint:gosec // G115: a fence is positive
	binary.BigEndian.PutUint64(frame[24:32], uint64(log.Offset)) //nolint:gosec // G115: an offset is not negative
	return append(frame, log.Data...)
}

// Drained says to a draining agent that no assignment comes any more on this connection: none is
// being written, and those sent came before it (B153).
type Drained struct {
	Type string `json:"type"`
}

func (d *Drained) validate() error {
	if d.Type != TypeDrained {
		return fmt.Errorf("type %q, not %q", d.Type, TypeDrained)
	}
	return nil
}
