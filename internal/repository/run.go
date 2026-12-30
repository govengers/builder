package repository

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/postgresadapter"
	"github.com/govengers/livewire/query"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository/internal/sqlc"
)

// runSQL is what the filterable reads of runs read from: the run with its project's name, which
// never changes, and when housekeeping took its files (run_files, B75), which is not live: a
// subscriber sees it with the run's next change or read. The reads list only the runs table as
// live.
var runSQL = &query.ResourceSQL{
	From: "runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id", IDColumn: "runs.id",
}

// RunFields are the fields of the runs resource: the API names and the SQL that reads them.
func RunFields() query.Fields {
	return query.Fields{
		{Name: "id", Type: query.TypeUUID, SQL: "runs.id", Filter: true, Sort: true},
		{Name: "project", Type: query.TypeText, SQL: "projects.name", Filter: true, Sort: true, Search: true},
		{Name: "recipe", Type: query.TypeText, SQL: "runs.recipe", Filter: true, Sort: true, Search: true},
		{Name: "kind", Type: query.TypeEnum, SQL: "runs.kind", Enum: enumValues(model.RecipeKinds()), Filter: true, Sort: true},
		{Name: "state", Type: query.TypeEnum, SQL: "runs.state", Enum: enumValues(model.RunStates()), Filter: true, Sort: true},
		{Name: "verdict", Type: query.TypeEnum, SQL: "runs.verdict", Enum: enumValues(model.Verdicts()), Filter: true, Sort: true, Nullable: true},
		{Name: "commit", Type: query.TypeText, SQL: "runs.commit_hash", Filter: true, Nullable: true},
		{Name: "requestedBy", Type: query.TypeUUID, SQL: "runs.requested_by", Filter: true},
		{Name: "createdAt", Type: query.TypeTime, SQL: "runs.created_at", Filter: true, Sort: true},
		{Name: "finishedAt", Type: query.TypeTime, SQL: "runs.finished_at", Filter: true, Sort: true, Nullable: true},
		// when the run ended, finished or cancelled: what the Live page's day is cut by (B43)
		{Name: "endedAt", Type: query.TypeTime, SQL: "coalesce(runs.finished_at, runs.cancelled_at)", Filter: true, Sort: true, Nullable: true},
		{Name: "filesPrunedAt", Type: query.TypeTime, SQL: "run_files.pruned_at", Filter: true, Nullable: true},
		// the agent a run was assigned to: the Fleet page's runs of an agent (B82, B83)
		{Name: "agentId", Type: query.TypeUUID, SQL: "runs.agent_id", Filter: true, Nullable: true},
	}
}

// RunningOnAgents narrows the runs to the running runs an agent holds (B82, B83), written as
// literals: every plan of a statement with it, the generic plan of a prepared statement included,
// matches the partial index runs_agent_running (00020), which a bound state never does.
func RunningOnAgents(builder *query.Builder) {
	builder.WriteString("runs.state = 'running' AND runs.agent_id IS NOT NULL")
}

// RunRepository stores runs.
type RunRepository struct {
	transactions transactions
}

// RunRepositoryOptions are the dependencies of a RunRepository; both are required.
type RunRepositoryOptions struct {
	Pool    *pgxpool.Pool
	Auditor Auditor
}

// NewRunRepository fails without the pool or the auditor.
func NewRunRepository(options *RunRepositoryOptions) (*RunRepository, error) {
	if options == nil {
		return nil, errors.New("run repository: options are required")
	}
	created, err := newTransactions(options.Pool, options.Auditor)
	if err != nil {
		return nil, err
	}
	return &RunRepository{transactions: created}, nil
}

// Announce writes a waiting run's row unchanged, so its live reads are taken again: not a change
// of the record, so not audited.
func (r *RunRepository) Announce(ctx context.Context, id uuid.UUID) error {
	if err := sqlc.New(r.transactions.pool).AnnounceWaitingRun(ctx, id); err != nil {
		return fmt.Errorf("announce run %s: %w", id, err)
	}
	return nil
}

// AnnounceQueued is Announce of a queued run.
func (r *RunRepository) AnnounceQueued(ctx context.Context, id uuid.UUID) error {
	if err := sqlc.New(r.transactions.pool).AnnounceQueuedRun(ctx, id); err != nil {
		return fmt.Errorf("announce run %s: %w", id, err)
	}
	return nil
}

// List reads one page of runs under the query's filter, sort and page.
func (r *RunRepository) List(ctx context.Context, listQuery *query.ListQuery) (*livewire.Page[model.Run], error) {
	page, err := postgresadapter.ListPage(ctx, r.transactions.pool, runSQL, listQuery, hydrateRuns)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return page, nil
}

// Get reads the one run the query names, or model.ErrNotFound.
func (r *RunRepository) Get(ctx context.Context, listQuery *query.ListQuery) (*model.Run, error) {
	page, err := r.List(ctx, listQuery)
	if err != nil {
		return nil, err
	}
	if len(page.Items) == 0 {
		return nil, model.ErrNotFound
	}
	return &page.Items[0], nil
}

// NewRunParameters is what Create writes: the run with the copies of its recipe and image (B61),
// who requested it and, for a run that waits for its push, the hash of its push token.
type NewRunParameters struct {
	// ID is the run's id, a UUIDv7 the caller made: a run with ref pins its commit under it before
	// the row exists (B75).
	ID     uuid.UUID
	Recipe model.Recipe
	Image  string
	Fresh  bool
	First  bool
	Last   bool
	// Line is the run's line (B142), empty for none.
	Line          string
	State         model.RunState
	Commit        *string
	PushTokenHash []byte
	RequestedBy   uuid.UUID
	// RequestID is the client's id of the request (B131), nil without one: a request repeated
	// with it answers the run the first one created.
	RequestID *uuid.UUID
}

// ErrOtherRequest is a request id the key already used for the project for a request that asked
// something else (another recipe, fresh, kind or ref): a client's mistake, a conflict (B131).
var ErrOtherRequest = fmt.Errorf("the request id names another request of the project: %w", model.ErrConflict)

// CreatedRun is a run Create stored or found: Repeated says a request with the same request id
// created it before; TokenTaken says the run holds the push token hash the caller gave, so the
// caller's token pushes (a new run, or a repeat whose run still waits for its push).
type CreatedRun struct {
	Run        *model.Run
	Repeated   bool
	TokenTaken bool
}

// Create stores a run of the project of that name: it holds the project with its recipes against
// an update (FOR SHARE, DAT-008), asks prepare for the run of that one version of it and stores
// the run, all in one transaction, so the run copies an image and recipes that belong together
// (B61). An unknown project is model.ErrNotFound.
func (r *RunRepository) Create(ctx context.Context, projectName string, prepare func(project model.Project) (NewRunParameters, error)) (*model.Run, error) {
	created, err := r.Request(ctx, projectName, nil, prepare)
	return created.Run, err
}

// Repeat is what a request with a request id asks (B131), so a repeat of it is answered by the
// run the first one created before the project is asked anything: a repeat whose recipe the
// project lost since still answers its run.
type Repeat struct {
	RequestedBy uuid.UUID
	RequestID   uuid.UUID
	Recipe      string
	Fresh       bool
	First       bool
	Last        bool
	// Commit is the ref's commit of a run with a ref, nil for a push.
	Commit *string
	// PushTokenHash is the hash of the new push token of a push, nil for a run with a ref.
	PushTokenHash []byte
}

// Request stores a run as Create does, or, when repeat names a request id the caller already
// used for the project, answers the run that request created (B131): then Repeated is set, and
// TokenTaken says whether that run took the repeat's push token hash. A repeat that asks
// something else is ErrOtherRequest. The audit row names the run, and a repeat as such.
func (r *RunRepository) Request(ctx context.Context, projectName string, repeat *Repeat, prepare func(project model.Project) (NewRunParameters, error)) (CreatedRun, error) {
	var created CreatedRun
	audited := map[string]string{"project": projectName}
	change := Change{Operation: "requestRun", Parameters: audited}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		row, err := queries.ShareProjectByName(ctx, projectName)
		if err != nil {
			return err
		}
		if repeat != nil {
			if created, err = repeatRun(ctx, queries, row.ID, *repeat); !errors.Is(err, errFirstRequest) {
				auditRequest(audited, created)
				return err
			}
		}
		project, err := withRecipes(ctx, r.transactions.database(ctx), row)
		if err != nil {
			return err
		}
		parameters, err := prepare(*project)
		if err != nil {
			return err
		}
		created, err = insertRun(ctx, queries, project.ID, parameters)
		auditRequest(audited, created)
		return err
	})
	if err != nil {
		return CreatedRun{}, fmt.Errorf("create a run of project %q: %w", projectName, mapError(err))
	}
	return created, nil
}

// insertRun stores the run of a project, or, when two first requests under one request id raced,
// answers the run the other stored (B131).
func insertRun(ctx context.Context, queries *sqlc.Queries, projectID uuid.UUID, parameters NewRunParameters) (CreatedRun, error) {
	recipe := parameters.Recipe
	if parameters.ID == uuid.Nil {
		id, err := uuid.NewV7()
		if err != nil {
			return CreatedRun{}, fmt.Errorf("make a run id: %w", err)
		}
		parameters.ID = id
	}
	stored, err := queries.InsertRun(ctx, sqlc.InsertRunParams{
		ID: parameters.ID, ProjectID: projectID, Recipe: recipe.Name, Command: recipe.Command, Units: unitsColumn(recipe), Parts: partsColumn(recipe),
		TimeoutSeconds: int32(recipe.Timeout / time.Second), //nolint:gosec // G115: model.Recipe bounds the timeout to a day
		Kind:           string(recipe.Kind), Image: parameters.Image, State: string(parameters.State),
		CommitHash: parameters.Commit, PushTokenHash: parameters.PushTokenHash, RequestedBy: parameters.RequestedBy, Fresh: parameters.Fresh,
		RequestID: parameters.RequestID, Line: optionalText(parameters.Line), FirstInProject: parameters.First, LastOfAll: parameters.Last,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return CreatedRun{}, ErrOtherRequest // the request id's run exists and asks something else
	}
	if err != nil {
		return CreatedRun{}, err
	}
	run, err := getRun(ctx, queries, stored.ID)
	if err != nil {
		return CreatedRun{}, err
	}
	return CreatedRun{Run: run, Repeated: stored.ID != parameters.ID, TokenTaken: tookToken(stored.PushTokenHash, parameters.PushTokenHash)}, nil
}

// errFirstRequest is a request id no earlier request of the caller used for the project.
var errFirstRequest = errors.New("the first request under its request id")

// repeatRun answers the run an earlier request with the repeat's request id created, or
// errFirstRequest. Two first requests at once both get errFirstRequest; InsertRun's conflict
// orders them.
func repeatRun(ctx context.Context, queries *sqlc.Queries, projectID uuid.UUID, repeat Repeat) (CreatedRun, error) {
	id, err := queries.GetRunIDByRequest(ctx, sqlc.GetRunIDByRequestParams{RequestedBy: repeat.RequestedBy, ProjectID: projectID, RequestID: &repeat.RequestID})
	if errors.Is(err, pgx.ErrNoRows) {
		return CreatedRun{}, errFirstRequest
	}
	if err != nil {
		return CreatedRun{}, err
	}
	hash, err := queries.RepeatRun(ctx, sqlc.RepeatRunParams{ID: id, Recipe: repeat.Recipe, Fresh: repeat.Fresh, FirstInProject: repeat.First, LastOfAll: repeat.Last, CommitHash: repeat.Commit, PushTokenHash: repeat.PushTokenHash})
	if errors.Is(err, pgx.ErrNoRows) {
		return CreatedRun{}, ErrOtherRequest
	}
	if err != nil {
		return CreatedRun{}, err
	}
	run, err := getRun(ctx, queries, id)
	if err != nil {
		return CreatedRun{}, err
	}
	return CreatedRun{Run: run, Repeated: true, TokenTaken: tookToken(hash, repeat.PushTokenHash)}, nil
}

// tookToken says whether a run holds the push token hash a request gave; a run with a ref has
// none to take.
func tookToken(held, given []byte) bool {
	return given != nil && bytes.Equal(held, given)
}

// auditRequest names the run of a request in its audit row, and of a repeat whether it replaced
// the run's push token (B131); never the token or its hash.
func auditRequest(audited map[string]string, created CreatedRun) {
	if created.Run == nil {
		return
	}
	audited["run"] = created.Run.ID.String()
	if created.Repeated {
		audited["repeated"] = "true"
		audited["pushTokenReplaced"] = strconv.FormatBool(created.TokenTaken)
	}
}

// Move reads a run, asks move for its next state and writes it with one guarded statement
// (B62): only while the run is still in the state move saw, so a move that lost a race (a cancel
// against a start) is model.ErrConflict and writes nothing. The database records the time the
// run entered the state. A move to the state the run is in writes nothing and answers the run.
// operation names the move in the audit row of a move outside the engine.
func (r *RunRepository) Move(ctx context.Context, id uuid.UUID, operation string, move func(current model.Run) (model.Run, error)) (*model.Run, error) {
	return r.move(ctx, id, operation, move, moveOptions{})
}

// MoveThen is Move whose move is followed by after in its transaction once it wrote, with the run
// as it is then; its error rolls the move back.
func (r *RunRepository) MoveThen(ctx context.Context, id uuid.UUID, operation string, move func(current model.Run) (model.Run, error), after func(ctx context.Context, moved model.Run) error) (*model.Run, error) {
	return r.move(ctx, id, operation, move, moveOptions{after: after})
}

// The most projects with work on its way read at once, far beyond an installation's.
const blockingProjectsBound = 10000

// BlockingProjects answers the names of the projects with work on its way that holds back the work
// that goes last (B174): queued or running split, for at most busy; running with units, for at most
// units; waiting for its source for at most waiting. In ctx's transaction, if it carries one.
func (r *RunRepository) BlockingProjects(ctx context.Context, busy, units, waiting time.Duration) ([]string, error) {
	names, err := sqlc.New(r.transactions.database(ctx)).ListBlockingProjects(ctx, sqlc.ListBlockingProjectsParams{
		BusySeconds: busy.Seconds(), UnitsSeconds: units.Seconds(), WaitingSeconds: waiting.Seconds(), Maximum: blockingProjectsBound + 1,
	})
	if err != nil {
		return nil, fmt.Errorf("list the projects with work on its way: %w", mapError(err))
	}
	if len(names) > blockingProjectsBound { // a project left out would not be seen to block
		return nil, fmt.Errorf("more than %d projects have work on its way: %w", blockingProjectsBound, model.ErrBlocked)
	}
	return names, nil
}

// MoveForAgent is Move as a frame of agent asks it, its verdict or its `stale`: none where its key
// is revoked or does not allow the run's project (model.ErrKeyExcludes, B175).
func (r *RunRepository) MoveForAgent(ctx context.Context, id, agent uuid.UUID, operation string, move func(current model.Run) (model.Run, error)) (*model.Run, error) {
	return r.move(ctx, id, operation, move, moveOptions{judge: &agent})
}

// MoveEndingUnits is Move of a run whose build and units end with it: after runs in the move's
// transaction once it wrote, with the run as it is then; its error rolls the move back, and a move
// that wrote nothing runs no after. The run's row is locked before it is read, the order of its
// units' ends and their handing out (B143): none deadlocks another, no unit is handed out between
// the move and after, and the move is decided on an end that committed meanwhile.
func (r *RunRepository) MoveEndingUnits(ctx context.Context, id uuid.UUID, operation string, move func(current model.Run) (model.Run, error), after func(ctx context.Context, moved model.Run) error) (*model.Run, error) {
	return r.move(ctx, id, operation, move, moveOptions{lockRun: true, after: after})
}

// MoveAtDeadline is Move of a waiting run whose deadline passed, guarded besides on the end of the
// collection's window it was moved past being maintenanceUntil (nil: none), the one the deadline
// was armed for: a window that moved it meanwhile wins, and the move is decided again on the run
// as it is then (B66, B117).
func (r *RunRepository) MoveAtDeadline(ctx context.Context, id uuid.UUID, operation string, maintenanceUntil *time.Time, move func(current model.Run) (model.Run, error)) (*model.Run, error) {
	return r.move(ctx, id, operation, move, moveOptions{guard: &maintenanceGuard{until: maintenanceUntil}})
}

// lockAnswerKey orders a move that judges its run's key against an answer of the same key (B74):
// one lock call on the finish.
func lockAnswerKey(ctx context.Context, queries *sqlc.Queries, current, next model.Run) error {
	if !judgesItsKey(current, next) {
		return nil
	}
	return queries.LockAnswerKey(ctx, next.AnswerKey().LockID())
}

// maintenanceGuard is the end of a collection's window a move expects the run to hold.
type maintenanceGuard struct{ until *time.Time }

// moveOptions are a move's additions: guard, the run's maintenance end it expects (nil: none),
// lockRun, its row locked before it is read, after, run in its transaction once it wrote (nil: none),
// and judge, the agent whose frame asks for it (nil: no agent's).
type moveOptions struct {
	judge   *uuid.UUID
	guard   *maintenanceGuard
	lockRun bool
	after   func(ctx context.Context, moved model.Run) error
}

// move is Move with options.
func (r *RunRepository) move(ctx context.Context, id uuid.UUID, operation string, move func(current model.Run) (model.Run, error), options moveOptions) (*model.Run, error) {
	var moved *model.Run
	audited := map[string]string{"id": id.String()}
	change := Change{Operation: operation, Parameters: audited}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		if options.lockRun {
			if _, err := queries.LockRun(ctx, id); err != nil {
				return err
			}
		}
		current, next, err := decideMove(ctx, queries, id, move)
		if err != nil {
			return err
		}
		if options.judge != nil { // after move, as moveAssignment
			if err := holdBinding(ctx, queries, *options.judge, id); err != nil {
				return err
			}
		}
		if err := lockAnswerKey(ctx, queries, *current, next); err != nil {
			return err
		}
		if next.State == current.State && next.Fence() == current.Fence() {
			moved = current // a repeated move, idempotent where the model allows it (B66); a raised fence is a move (B83)
			return errNoChange
		}
		parameters := toMoveRunParameters(next, *current)
		parameters.Judged = judgesItsKey(*current, next)
		if options.guard != nil {
			parameters.GuardMaintenance, parameters.ExpectedMaintenanceUntil = true, options.guard.until
		}
		moved, err = writeDecidedMove(ctx, queries, decidedMove{id: id, next: next, current: *current, parameters: parameters, move: move, after: options.after})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("move run %s: %w", id, mapError(err))
	}
	return moved, nil
}

// MoveRefused moves a run through the states of a refused intake in one transaction, each step
// one guarded statement (B62): a waiting run is finished errored, one whose tree is over B71's
// bounds after it was queued, so its intake has its time, and before anyone can offer it (B92).
// Such a run was never queued to execute, so it keeps no line and replaces no other run (B142). A step that finds the
// run in another state than it decided on is model.ErrConflict and nothing is written.
func (r *RunRepository) MoveRefused(ctx context.Context, id uuid.UUID, moves ...func(current model.Run) (model.Run, error)) (*model.Run, error) {
	return r.endAtIntake(ctx, "refuseRun", id, intakeEnd{refused: true}, moves)
}

// MoveUnplanned is MoveRefused for a run whose planning failed for good (B143). Its tree was
// counted within the bounds and is a base, so pack, the header of its push, is written with it
// (B167), nil for none.
func (r *RunRepository) MoveUnplanned(ctx context.Context, id uuid.UUID, pack *model.PushedPack, moves ...func(current model.Run) (model.Run, error)) (*model.Run, error) {
	return r.endAtIntake(ctx, "endUnplannedRun", id, intakeEnd{pack: pack}, moves)
}

// intakeEnd is what becomes of the push of a run that its intake ends: a refused tree becomes no
// base, so a header kept for it goes in the same transaction (the database's trigger does not see
// a refusal that queues the run first); an unplanned run's header is written, nil for none.
type intakeEnd struct {
	refused bool
	pack    *model.PushedPack
}

func (r *RunRepository) endAtIntake(ctx context.Context, operation string, id uuid.UUID, end intakeEnd, moves []func(current model.Run) (model.Run, error)) (*model.Run, error) {
	var refused *model.Run
	change := Change{Operation: operation, Parameters: map[string]string{"id": id.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		for _, move := range moves {
			if _, err := moveWithin(ctx, queries, id, move); err != nil {
				return err
			}
		}
		if err := queries.ForgetRunLine(ctx, id); err != nil {
			return err
		}
		var err error
		if refused, err = getRun(ctx, queries, id); err != nil {
			return err
		}
		switch {
		case end.refused:
			return queries.DeletePushedPack(ctx, id)
		case end.pack != nil:
			return insertPushedPack(ctx, queries, refused.ProjectID, id, *end.pack)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", operation, id, mapError(err))
	}
	return refused, nil
}

// queues says whether the move puts a run of a line into the queue (B142).
func queues(current, next model.Run) bool {
	return current.State == model.RunStateWaiting && next.State == model.RunStateQueued && next.Line != ""
}

// lineMove answers what the run that next queues is to become, under its line's lock: next
// itself, or cancelled when a newer run of the line was queued before it (B142).
func lineMove(ctx context.Context, queries *sqlc.Queries, current, next model.Run) (model.Run, error) {
	if !queues(current, next) {
		return next, nil
	}
	key := fmt.Sprintf("%s %s %s %s", next.RequestedBy, next.ProjectID, next.Line, next.Recipe.Name)
	if err := queries.LockRunLine(ctx, key); err != nil {
		return next, err
	}
	newer, err := queries.GetNewerQueuedRun(ctx, sqlc.GetNewerQueuedRunParams{
		Older: next.ID, RequestedBy: next.RequestedBy, ProjectID: next.ProjectID, Recipe: next.Recipe.Name, Line: next.Line,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return next, nil
	}
	if err != nil {
		return next, err
	}
	return current.Aborted(model.SummarySuperseded(newer))
}

// supersededPage is one statement's share of the runs a queue replaces.
const supersededPage = 1000

// supersede cancels, as next is queued, the older runs of its line that have not started (B142),
// every one of them, and names them in the queue's audit row. It runs under the line's lock. A
// run that was replaced itself replaces none.
func supersede(ctx context.Context, queries *sqlc.Queries, next model.Run, audited map[string]string) error {
	if next.State != model.RunStateQueued || next.Line == "" {
		return nil
	}
	// the split runs, then their parts: the one order of a transaction that locks both, so a
	// cancel of a split run and of its parts never waits for this one while this one waits for it
	if err := queries.LockSplitRunsOfLine(ctx, sqlc.LockSplitRunsOfLineParams{
		RequestedBy: next.RequestedBy, ProjectID: next.ProjectID, Recipe: next.Recipe.Name, Line: next.Line, Newer: next.ID,
	}); err != nil {
		return err
	}
	if err := queries.LockPartsOfLine(ctx, sqlc.LockPartsOfLineParams{
		RequestedBy: next.RequestedBy, ProjectID: next.ProjectID, Recipe: next.Recipe.Name, Line: next.Line, Newer: next.ID,
	}); err != nil {
		return err
	}
	var names []string
	for {
		replaced, err := queries.SupersedeRuns(ctx, sqlc.SupersedeRunsParams{
			Summary: model.SummarySuperseded(next.ID), RequestedBy: next.RequestedBy, ProjectID: next.ProjectID,
			Recipe: next.Recipe.Name, Line: next.Line, Newer: next.ID, Maximum: supersededPage,
		})
		if err != nil {
			return err
		}
		for _, run := range replaced {
			names = append(names, run.ID.String())
			if !run.Split {
				continue
			}
			cancelled := model.Run{ID: run.ID, State: model.RunStateCancelled}
			if err := queries.CancelOpenParts(ctx, sqlc.CancelOpenPartsParams{Summary: model.SummaryParentEnded(cancelled), ParentRun: run.ID}); err != nil {
				return err
			}
		}
		if len(replaced) < supersededPage {
			break
		}
	}
	if len(names) > 0 {
		audited["superseded"] = strings.Join(names, ",")
	}
	return nil
}

// decidedMove is a move decided on the run as it was read: what writeDecidedMove writes.
type decidedMove struct {
	id            uuid.UUID
	next, current model.Run
	parameters    sqlc.MoveRunParams
	move          func(current model.Run) (model.Run, error)
	after         func(ctx context.Context, moved model.Run) error
}

// writeDecidedMove writes a decided move and runs its after with the run as written; a move that
// lost its guard is decided again (retryLostMove) and writes nothing (errNoChange).
func writeDecidedMove(ctx context.Context, queries *sqlc.Queries, decided decidedMove) (*model.Run, error) {
	written, err := writeMove(ctx, queries, decided.next, decided.current, decided.parameters)
	if err != nil {
		return nil, err
	}
	if written == 0 {
		moved, err := retryLostMove(ctx, queries, decided.id, decided.move)
		if err != nil {
			return nil, err
		}
		return moved, errNoChange
	}
	moved, err := getRun(ctx, queries, decided.id)
	if err != nil || decided.after == nil {
		return moved, err
	}
	return moved, decided.after(ctx, *moved)
}

// writeMove writes a decided move: its assignment first (B83), then the run with one guarded
// statement (B62). It answers 0 when either guard lost to another move, nothing written.
func writeMove(ctx context.Context, queries *sqlc.Queries, next, current model.Run, parameters sqlc.MoveRunParams) (int64, error) {
	if err := oneAgent(next, current); err != nil {
		return 0, err
	}
	kept, err := writeAssignment(ctx, queries, next.Assignment, current.Assignment)
	if err != nil || !kept {
		return 0, err
	}
	written, err := queries.MoveRun(ctx, parameters)
	if err == nil && written > 0 && judgesItsKey(current, next) && !next.Files.None() {
		err = keepFilesManifest(ctx, queries, next.ID) // the run may be answered from: with these files only
	}
	return written, err
}

// oneAgent refuses a move that would give a run's assignment another agent than the run's:
// every assignment of a run goes to the one agent the run names, the first assignment's (B123).
func oneAgent(next, current model.Run) error {
	if next.Assignment == nil {
		return nil
	}
	agent := next.Assignment.Agent
	// a run moved off an agent is queued with that agent's given-up assignment: the one thing
	// another agent takes over
	leftBehind := current.State == model.RunStateQueued && current.Moved() != nil
	if next.AgentID == nil || *next.AgentID != agent || (current.AgentID != nil && *current.AgentID != agent && !leftBehind) {
		return fmt.Errorf("run %s's assignment names agent %s, not the run's: %w", next.ID, agent, model.ErrInvalid)
	}
	return nil
}

// moveWithin is one guarded move inside a transaction; losing its guard is model.ErrConflict.
func moveWithin(ctx context.Context, queries *sqlc.Queries, id uuid.UUID, move func(current model.Run) (model.Run, error)) (*model.Run, error) {
	current, next, err := decideMove(ctx, queries, id, move)
	if err != nil {
		return nil, err
	}
	written, err := writeMove(ctx, queries, next, *current, toMoveRunParameters(next, *current))
	if err != nil {
		return nil, err
	}
	if written == 0 {
		return nil, fmt.Errorf("run %s moved meanwhile: %w", id, model.ErrConflict)
	}
	return getRun(ctx, queries, id)
}

// OpenRunsAmong answers which of the project's runs ids are still open (`waiting`, `queued` or
// `running`), the runs whose bases are their workspace commits (B68, B117).
func (r *RunRepository) OpenRunsAmong(ctx context.Context, project uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]bool, error) {
	open := map[uuid.UUID]bool{}
	if len(ids) == 0 {
		return open, nil
	}
	rows, err := sqlc.New(r.transactions.database(ctx)).OpenRunsAmong(ctx, sqlc.OpenRunsAmongParams{ProjectID: project, Ids: ids})
	if err != nil {
		return nil, fmt.Errorf("open runs of project %s: %w", project, mapError(err))
	}
	for _, id := range rows {
		open[id] = true
	}
	return open, nil
}

// TreeTotals answers the totals of a tree of the project that a run counted (B92), and false
// when no run counted it.
func (r *RunRepository) TreeTotals(ctx context.Context, project uuid.UUID, tree string) (model.TreeTotals, bool, error) {
	row, err := sqlc.New(r.transactions.database(ctx)).GetTreeTotals(ctx, sqlc.GetTreeTotalsParams{ProjectID: project, TreeHash: &tree})
	if errors.Is(err, pgx.ErrNoRows) {
		return model.TreeTotals{}, false, nil
	}
	if err != nil {
		return model.TreeTotals{}, false, fmt.Errorf("totals of tree %s: %w", tree, mapError(err))
	}
	return model.TreeTotals{Files: row.Files, Bytes: row.Bytes, Submodules: row.Submodules}, true, nil
}

// judgesItsKey says whether the move finishes an executed run with a verdict of the recipe, the
// verdict an answer from the record of its key reads (B74).
func judgesItsKey(current, next model.Run) bool {
	// a split run's verdict is its parts' (B137): it is never looked up
	return current.State == model.RunStateRunning && !current.Split() && next.State == model.RunStateFinished &&
		(next.Verdict == model.VerdictGreen || next.Verdict == model.VerdictRed)
}

// decideMove reads the run and asks move for its next state.
func decideMove(ctx context.Context, queries *sqlc.Queries, id uuid.UUID, move func(current model.Run) (model.Run, error)) (*model.Run, model.Run, error) {
	current, err := getRun(ctx, queries, id)
	if err != nil {
		return nil, model.Run{}, err
	}
	next, err := move(*current)
	return current, next, err
}

// retryLostMove decides a move that lost its guarded statement to another move once more, on the
// state that won: a move that is now idempotent (a second queue of the same snapshot racing the
// first) answers the run, any other is model.ErrConflict (B62, B66).
func retryLostMove(ctx context.Context, queries *sqlc.Queries, id uuid.UUID, move func(current model.Run) (model.Run, error)) (*model.Run, error) {
	latest, again, err := decideMove(ctx, queries, id, move)
	if err != nil {
		return nil, err
	}
	if again.State != latest.State || again.Fence() != latest.Fence() {
		return nil, fmt.Errorf("run %s became %s meanwhile: %w", id, latest.State, model.ErrConflict)
	}
	return latest, nil
}

// PushTokenHash answers the hash of a run's push token, nil for a run that waits for no push, or
// model.ErrNotFound.
func (r *RunRepository) PushTokenHash(ctx context.Context, id uuid.UUID) ([]byte, error) {
	hash, err := sqlc.New(r.transactions.database(ctx)).GetRunPushTokenHash(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("push token of run %s: %w", id, mapError(err))
	}
	return hash, nil
}

// ByID reads a run, or model.ErrNotFound.
func (r *RunRepository) ByID(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	var run *model.Run
	err := r.transactions.atOneMoment(ctx, func(queries *sqlc.Queries) (err error) {
		run, err = getRun(ctx, queries, id)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("run %s: %w", id, mapError(err))
	}
	return run, nil
}

// ByIDAt reads one run as ByID does, and the database's clock at the read.
func (r *RunRepository) ByIDAt(ctx context.Context, id uuid.UUID) (*model.Run, time.Time, error) {
	var run *model.Run
	var readAt time.Time
	err := r.transactions.atOneMoment(ctx, func(queries *sqlc.Queries) error {
		read := time.Now()
		row, err := queries.GetRunAt(ctx, id)
		if err != nil {
			return err
		}
		run, readAt = toRun(row.Run, row.Project, row.FilesPrunedAt), row.ReadAt
		run.SplitQueuedAt, run.SplitRedAt = timeOf(row.SplitQueuedAt), redSince(read, row.SplitRedAt, row.ReadAt)
		return withAssignments(ctx, queries, []*model.Run{run})
	})
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("run %s: %w", id, mapError(err))
	}
	return run, readAt, nil
}

// openRunsPage is how many open runs one query reads.
const openRunsPage = 500

// ProjectLimits answers the most runs executing at once of each project that bounds them (B139),
// read a page at a time.
func (r *RunRepository) ProjectLimits(ctx context.Context) (map[uuid.UUID]int, error) {
	queries := sqlc.New(r.transactions.database(ctx))
	limits := map[uuid.UUID]int{}
	after := uuid.Nil
	for {
		page, err := queries.ListProjectLimits(ctx, sqlc.ListProjectLimitsParams{After: after, PageSize: openRunsPage})
		if err != nil {
			return nil, fmt.Errorf("the projects' limits: %w", mapError(err))
		}
		for _, row := range page {
			limits[row.ID] = int(row.MaximumRunning)
		}
		if len(page) < openRunsPage {
			return limits, nil
		}
		after = page[len(page)-1].ID
	}
}

// InStates reads every run in the states, oldest first, a page at a time.
func (r *RunRepository) InStates(ctx context.Context, states ...model.RunState) ([]model.Run, error) {
	return r.inStates(ctx, nil, states)
}

// PageBound gives one page of a read its bound, and what releases it; nil is no bound.
type PageBound func(ctx context.Context) (context.Context, context.CancelFunc)

func (b PageBound) of(ctx context.Context) (context.Context, context.CancelFunc) {
	if b == nil {
		return ctx, func() {}
	}
	return b(ctx)
}

// InStatesEachPageWithin reads every run in the states like InStates, each page with its
// assignments within a bound of its own, so a long list on a slow database still completes page by
// page.
func (r *RunRepository) InStatesEachPageWithin(ctx context.Context, page PageBound, states ...model.RunState) ([]model.Run, error) {
	return r.inStates(ctx, page, states)
}

// inStates reads the runs in the states a page at a time, each within bound where there is one.
func (r *RunRepository) inStates(ctx context.Context, bound PageBound, states []model.RunState) ([]model.Run, error) {
	var runs []model.Run
	parameters := sqlc.ListRunsInStatesParams{States: enumValues(states), Maximum: openRunsPage}
	for {
		page, err := r.pageInStates(ctx, bound, parameters)
		if err != nil {
			return nil, fmt.Errorf("list the runs in %v: %w", states, err)
		}
		for _, run := range page {
			runs = append(runs, *run)
		}
		if len(page) < openRunsPage {
			return runs, nil
		}
		last := page[len(page)-1]
		parameters.AfterCreatedAt, parameters.AfterID = last.CreatedAt, last.ID
	}
}

// pageInStates reads one page of runs in their states with their assignments.
func (r *RunRepository) pageInStates(ctx context.Context, bound PageBound, parameters sqlc.ListRunsInStatesParams) (page []*model.Run, err error) {
	ctx, cancel := bound.of(ctx)
	defer cancel()
	err = r.transactions.atOneMoment(ctx, func(queries *sqlc.Queries) (err error) {
		page, err = readPageInStates(ctx, queries, parameters)
		return err
	})
	return page, err
}

func readPageInStates(ctx context.Context, queries *sqlc.Queries, parameters sqlc.ListRunsInStatesParams) ([]*model.Run, error) {
	read := time.Now()
	rows, err := queries.ListRunsInStates(ctx, parameters)
	if err != nil {
		return nil, mapError(err)
	}
	page := make([]*model.Run, 0, len(rows))
	for _, row := range rows {
		run := withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName)
		run.SplitQueuedAt, run.SplitRedAt = timeOf(row.SplitQueuedAt), redSince(read, row.SplitRedAt, row.ReadAt)
		page = append(page, run)
	}
	return page, withAssignments(ctx, queries, page)
}

// NewestJudgedRun reads the newest executed run of the key that the recipe judged green or red,
// newest by its judged order (B74), or model.ErrNotFound when there is none or it finished more
// than maximumAge ago by the database's clock: one indexed read.
func (r *RunRepository) NewestJudgedRun(ctx context.Context, key model.AnswerKey, maximumAge time.Duration) (*model.Run, error) {
	shardIndex, shardTotal := shardColumns(key.Shard)
	row, err := sqlc.New(r.transactions.database(ctx)).NewestJudgedRun(ctx, sqlc.NewestJudgedRunParams{
		ShardIndex: shardIndex, ShardTotal: shardTotal,
		ProjectID: key.Project, TreeHash: &key.Tree, ImageDigest: &key.ImageDigest,
		WorkspaceCommit: &key.WorkspaceCommit, ExecutionPolicy: &key.ExecutionPolicy, Command: key.Command, Units: keyUnits(key), Kind: string(key.Kind),
		TimeoutSeconds:    int32(key.Timeout / time.Second), //nolint:gosec // G115: model.Recipe bounds the timeout to a day
		MaximumAgeSeconds: maximumAge.Seconds(),
	})
	if err != nil {
		return nil, fmt.Errorf("read the newest judged run of tree %s: %w", key.Tree, mapError(err))
	}
	if !row.WithinAge {
		return nil, fmt.Errorf("the newest judged run of tree %s is older than %s: %w", key.Tree, maximumAge, model.ErrNotFound)
	}
	// the answering run serves its key and verdict only: its requester's name is not read here
	run := toRun(row.Run, row.Project, nil)
	run.JudgedOrder = row.Run.JudgedOrder
	return run, nil
}

// Answer moves a queued run to its answer from the record (B74) in the one guarded statement
// AnswerRun: next is the answered run (model.Run.Answered), and the statement writes it only while
// the run is queued and its source still is the newest judged run of key, green, within
// maximumAge by the database's clock. Otherwise nothing is written and the answer is
// model.ErrConflict. It takes the key's lock first, which the finish of an executed run of the
// key takes too (Move): an answer and a red of the same key are ordered.
func (r *RunRepository) Answer(ctx context.Context, id uuid.UUID, key model.AnswerKey, maximumAge time.Duration, move func(current model.Run) (model.Run, error)) (*model.Run, error) {
	var answered *model.Run
	change := Change{Operation: "answerRun", Parameters: map[string]string{"id": id.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		_, next, err := decideMove(ctx, queries, id, move)
		if err != nil {
			return err
		}
		// After the key's lock, a red of the key that finished before is committed and seen;
		// after the run's row lock, a move that held the row (a cancel that rolls back) is over,
		// so the age is checked now, not before the wait.
		if err := queries.LockAnswerKey(ctx, key.LockID()); err != nil {
			return err
		}
		if _, err := queries.LockQueuedRun(ctx, id); err != nil {
			return err
		}
		// The source's files are held against housekeeping for this transaction (B75): an answer
		// names only a source whose log is kept, and housekeeping keeps it while the answer is
		// within the retention.
		if err := keepSourceFiles(ctx, queries, *next.AnsweredFrom); err != nil {
			return err
		}
		shardIndex, shardTotal := shardColumns(key.Shard)
		written, err := queries.AnswerRun(ctx, sqlc.AnswerRunParams{
			ShardIndex: shardIndex, ShardTotal: shardTotal,
			ID: id, Summary: next.Summary, TreeHash: &key.Tree, ImageDigest: &key.ImageDigest, WorkspaceCommit: &key.WorkspaceCommit,
			ExecutionPolicy: &key.ExecutionPolicy, AnsweredFrom: next.AnsweredFrom, ServerVersion: optionalText(next.ServerVersion),
			SavedSeconds: new(int32(*next.SavedSeconds)), //nolint:gosec // G115: model.Run.Answered bounds it to a day
			ProjectID:    key.Project, Command: key.Command, Units: keyUnits(key), Kind: string(key.Kind),
			TimeoutSeconds:    int32(key.Timeout / time.Second), //nolint:gosec // G115: model.Recipe bounds the timeout to a day
			MaximumAgeSeconds: maximumAge.Seconds(),
		})
		if err != nil {
			return err
		}
		if written == 0 {
			return fmt.Errorf("run %s is no longer queued, or its source no longer answers it: %w", id, model.ErrConflict)
		}
		if err := queries.CopyRunBlobs(ctx, sqlc.CopyRunBlobsParams{RunID: id, SourceRunID: *next.AnsweredFrom}); err != nil {
			return err
		}
		if answered, err = getRun(ctx, queries, id); err != nil {
			return err
		}
		return holdsSourceFiles(ctx, queries, *answered)
	})
	if err != nil {
		return nil, fmt.Errorf("answer run %s: %w", id, mapError(err))
	}
	return answered, nil
}

// holdsSourceFiles refuses, model.ErrConflict, an answered run whose files are not exactly its
// source's: a name both hold with other contents, or one the copy left out (B140).
func holdsSourceFiles(ctx context.Context, queries *sqlc.Queries, answered model.Run) error {
	source, err := getRun(ctx, queries, *answered.AnsweredFrom)
	if err != nil || source.Files.None() {
		return err
	}
	files, err := runFiles(ctx, queries, answered.ID)
	if err != nil {
		return err
	}
	if model.FilesManifest(files) != source.FilesManifest {
		return fmt.Errorf("run %s holds other files than its source %s: %w", answered.ID, source.ID, model.ErrConflict)
	}
	return nil
}

// keepSourceFiles holds the source's row of run_files FOR SHARE, recording its end first when the
// backfill has not yet; model.ErrConflict when housekeeping took its files.
func keepSourceFiles(ctx context.Context, queries *sqlc.Queries, source uuid.UUID) error {
	if err := queries.RecordSourceEnd(ctx, source); err != nil {
		return err
	}
	kept, err := queries.KeepSourceFiles(ctx, source)
	if err != nil {
		return err
	}
	if !kept {
		return fmt.Errorf("the files of run %s were pruned: %w", source, model.ErrConflict)
	}
	return nil
}

func getRun(ctx context.Context, queries *sqlc.Queries, id uuid.UUID) (*model.Run, error) {
	read := time.Now()
	row, err := queries.GetRun(ctx, id)
	if err != nil {
		return nil, err
	}
	run := withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName)
	run.SplitQueuedAt, run.SplitRedAt = timeOf(row.SplitQueuedAt), redSince(read, row.SplitRedAt, row.ReadAt)
	return run, withAssignments(ctx, queries, []*model.Run{run})
}

func toMoveRunParameters(run model.Run, current model.Run) sqlc.MoveRunParams {
	expected := current.State
	stages := run.Stages
	parameters := sqlc.MoveRunParams{
		ID: run.ID, ExpectedState: string(expected), State: string(run.State), Summary: run.Summary, CancelledBy: run.CancelledBy,
		CommitHash: optionalText(run.Commit), TreeHash: optionalText(run.Tree), Verdict: optionalText(string(run.Verdict)),
		ImageDigest: optionalText(run.ImageDigest), ServerVersion: optionalText(run.ServerVersion), TimedOut: run.TimedOut,
		PushBeganAt: stages.PushBegan, PushReceivedAt: stages.PushReceived, PackBytes: stages.PackBytes, PackObjects: stages.PackObjects,
		SlotGrantedAt: stages.SlotGranted, CheckoutBeganAt: stages.CheckoutBegan, CheckoutEndedAt: stages.CheckoutEnded,
		CheckoutFiles: stages.CheckoutFiles, CheckoutBytes: stages.CheckoutBytes, SandboxPreparedAt: stages.SandboxPrepared,
		ImageReadyAt: stages.ImageReady, NetworkCreatedAt: stages.NetworkCreated, ContainerCreatedAt: stages.ContainerCreated,
		SandboxCreatedAt: stages.SandboxCreated, CommandStartedAt: stages.CommandStarted, CommandEndedAt: stages.CommandEnded, SandboxRemovedAt: stages.SandboxRemoved,
		LogBytes: stages.LogBytes, DeliveredAt: stages.Delivered, ReportedAt: stages.Reported, AgentStages: agentStagesOf(stages.Agent), Load: loadColumnOf(run.Load),
		AnsweredFrom:    run.AnsweredFrom,
		WorkspaceCommit: optionalText(run.WorkspaceCommit), ExecutionPolicy: optionalText(run.ExecutionPolicy),
		AgentID: run.AgentID,
	}
	if run.SavedSeconds != nil {
		parameters.SavedSeconds = new(int32(*run.SavedSeconds)) //nolint:gosec // G115: a recipe's day fits 32 bits
	}
	if totals := run.TreeTotals; totals != nil {
		parameters.TreeFiles, parameters.TreeBytes, parameters.TreeSubmodules = &totals.Files, &totals.Bytes, &totals.Submodules
	}
	if run.ExitCode != nil {
		parameters.ExitCode = new(int32(*run.ExitCode)) //nolint:gosec // G115: an exit code fits 32 bits
	}
	return parameters
}

// agentStagesOf is the column of an agent's stages (B99), none without them.
func agentStagesOf(stages model.AgentStages) []byte {
	if stages == nil {
		return nil
	}
	encoded, err := json.Marshal(stages)
	if err != nil {
		panic(fmt.Sprintf("repository: an agent's stages do not encode: %v", err)) // durations by name only
	}
	return encoded
}

// agentStagesFrom reads the column of an agent's stages; what does not parse reads as none.
func agentStagesFrom(column []byte) model.AgentStages {
	stages, err := model.ParseAgentStages(column)
	if err != nil {
		return nil // written by agentStagesOf only: never
	}
	return stages
}

// loadColumnOf is the column of an agent's load (B133), none without it.
func loadColumnOf(load *model.Load) []byte {
	if load == nil {
		return nil
	}
	encoded, err := json.Marshal(load)
	if err != nil {
		panic(fmt.Sprintf("repository: an agent's load does not encode: %v", err)) // parsed numbers only
	}
	return encoded
}

// loadFrom reads the column of an agent's load; what does not parse reads as none.
func loadFrom(column []byte) *model.Load {
	load, err := model.ParseLoad(column)
	if err != nil {
		return nil // written by loadColumnOf only: never
	}
	return load
}

// hydrateRuns reads a page's runs by id (postgresadapter.Hydrate), with their assignments, which
// say why a run left its first agent.
func hydrateRuns(ctx context.Context, database postgresadapter.DBTX, rows []postgresadapter.PageRow) (map[uuid.UUID]model.Run, error) {
	queries := sqlc.New(database)
	found, err := queries.ListRunsByIDs(ctx, postgresadapter.PageIDs(rows))
	if err != nil {
		return nil, err
	}
	page := make([]*model.Run, 0, len(found))
	for _, row := range found {
		page = append(page, withNames(toRun(row.Run, row.Project, row.FilesPrunedAt), row.RequestedByName, row.AgentName))
	}
	if err := withAssignments(ctx, queries, page); err != nil {
		return nil, err
	}
	runs := make(map[uuid.UUID]model.Run, len(page))
	for _, run := range page {
		runs[run.ID] = *run
	}
	return runs, nil
}

// withNames sets the names of the keys that requested and executes the run, which only the API's
// reads join (they are shown); the server's own reads leave them empty.
func withNames(run *model.Run, requestedByName string, agentName *string) *model.Run {
	run.RequestedByName = requestedByName
	if agentName != nil {
		run.AgentName = *agentName
	}
	return run
}

func timeOf(column *time.Time) time.Time {
	if column == nil {
		return time.Time{}
	}
	return *column
}

// redSince is when since was on this process's monotonic clock, zero without since: its age
// between the database's clock at since and at now, counted back from read, taken before the read.
func redSince(read time.Time, since *time.Time, now time.Time) time.Time {
	if since == nil {
		return time.Time{}
	}
	return read.Add(-now.Sub(*since))
}

func textOf(column *string) string {
	if column == nil {
		return ""
	}
	return *column
}

func toRun(row sqlc.Run, project string, filesPrunedAt *time.Time) *model.Run {
	run := &model.Run{
		ID: row.ID, ProjectID: row.ProjectID, Project: project, State: model.RunState(row.State), Image: row.Image,
		Files: partFilesOf(row.PartFiles), FilesManifest: *cmp.Or(row.FilesManifest, new(string)),
		Recipe: model.Recipe{
			Name: row.Recipe, Command: row.Command, Units: unitsOf(row.Units), Parts: partsOf(row.Parts), Timeout: time.Duration(row.TimeoutSeconds) * time.Second, Kind: model.RecipeKind(row.Kind),
		},
		TimedOut: row.TimedOut, Summary: row.Summary, RequestedBy: row.RequestedBy, CancelledBy: row.CancelledBy, CreatedAt: row.CreatedAt,
		QueuedAt: row.QueuedAt, StartedAt: row.StartedAt, FinishedAt: row.FinishedAt, CancelledAt: row.CancelledAt,
		Fresh: row.Fresh, First: row.FirstInProject, Last: row.LastOfAll, AnsweredFrom: row.AnsweredFrom, Pushed: row.PushTokenHash != nil, FilesPrunedAt: filesPrunedAt,
		MaintenanceUntil: row.MaintenanceUntil,
		Stages: model.Stages{
			PushBegan: row.PushBeganAt, PushReceived: row.PushReceivedAt, PackBytes: row.PackBytes, PackObjects: row.PackObjects,
			SlotGranted: row.SlotGrantedAt, CheckoutBegan: row.CheckoutBeganAt, CheckoutEnded: row.CheckoutEndedAt,
			CheckoutFiles: row.CheckoutFiles, CheckoutBytes: row.CheckoutBytes, SandboxPrepared: row.SandboxPreparedAt,
			ImageReady: row.ImageReadyAt, NetworkCreated: row.NetworkCreatedAt, ContainerCreated: row.ContainerCreatedAt,
			SandboxCreated: row.SandboxCreatedAt,
			CommandStarted: row.CommandStartedAt, CommandEnded: row.CommandEndedAt, SandboxRemoved: row.SandboxRemovedAt,
			LogBytes: row.LogBytes, Delivered: row.DeliveredAt, Reported: row.ReportedAt, Agent: agentStagesFrom(row.AgentStages),
		},
	}
	run.Load, run.Line, run.FirstFailure = loadFrom(row.Load), textOf(row.Line), firstFailureOf(row.FirstFailure)
	if row.WorkspaceCommit != nil {
		run.WorkspaceCommit = *row.WorkspaceCommit
	}
	if row.ExecutionPolicy != nil {
		run.ExecutionPolicy = *row.ExecutionPolicy
	}
	if row.SavedSeconds != nil {
		run.SavedSeconds = new(int(*row.SavedSeconds))
	}
	if row.ServerVersion != nil {
		run.ServerVersion = *row.ServerVersion
	}
	if row.Verdict != nil {
		run.Verdict = model.Verdict(*row.Verdict)
	}
	if row.CommitHash != nil {
		run.Commit = *row.CommitHash
	}
	if row.ImageDigest != nil {
		run.ImageDigest = *row.ImageDigest
	}
	run.AgentID = row.AgentID
	run.ParentRun, run.PartMergedAt = row.ParentRun, row.PartMergedAt
	if row.Part != nil {
		run.Part = *row.Part
	}
	if row.ShardIndex != nil && row.ShardTotal != nil {
		run.Shard = model.Shard{Index: int(*row.ShardIndex), Total: int(*row.ShardTotal)}
	}
	if row.TreeHash != nil {
		run.Tree = *row.TreeHash
	}
	if row.ExitCode != nil {
		run.ExitCode = new(int(*row.ExitCode))
	}
	if row.TreeFiles != nil && row.TreeBytes != nil && row.TreeSubmodules != nil {
		run.TreeTotals = &model.TreeTotals{Files: *row.TreeFiles, Bytes: *row.TreeBytes, Submodules: *row.TreeSubmodules}
	}
	return run
}

func optionalText(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

func enumValues[T ~string](values []T) []string {
	texts := make([]string, 0, len(values))
	for _, value := range values {
		texts = append(texts, string(value))
	}
	return texts
}

// figuresPage bounds one page of the figures' rebuild.
const figuresPage = 1000

// ForFigures hands each page of what the live figures are rebuilt from to each, in id order: the
// open runs, the runs that ended since endedSince and those that got their slot since slotSince.
// Every page is read in one REPEATABLE READ snapshot, so the pages fit together and nothing is
// cut off.
func (r *RunRepository) ForFigures(ctx context.Context, endedSince, slotSince time.Time, each func(runs []model.Run) error) error {
	err := pgx.BeginTxFunc(ctx, r.transactions.pool, oneState, func(transaction pgx.Tx) error {
		queries := sqlc.New(transaction)
		after := uuid.Nil
		for {
			rows, err := queries.ListRunsForFigures(ctx, sqlc.ListRunsForFiguresParams{
				AfterID: after, EndedSince: endedSince, SlotSince: slotSince, Maximum: figuresPage,
			})
			if err != nil {
				return err
			}
			runs := make([]model.Run, 0, len(rows))
			for _, row := range rows {
				runs = append(runs, *toRun(row.Run, row.Project, nil)) // the files' state matters to neither facts nor figures
			}
			if len(runs) > 0 {
				if err := each(runs); err != nil {
					return err
				}
			}
			if len(rows) < figuresPage {
				return nil
			}
			after = rows[len(rows)-1].Run.ID
		}
	})
	if err != nil {
		return fmt.Errorf("runs for the figures: %w", err)
	}
	return nil
}

// RecordMaintenance records until, the end of the collection's window that refused a push of the
// waiting run, which moves its waiting deadline (B66, B117), guarded on the run waiting and on
// until being later than the end recorded: no state changes (B62). Outside the engine it writes
// its own audit row (INT-001); a write that moves nothing writes none. It answers whether it
// wrote.
func (r *RunRepository) RecordMaintenance(ctx context.Context, id uuid.UUID, until time.Time) (bool, error) {
	written := false
	change := Change{Operation: "recordRunMaintenance", Parameters: map[string]string{"id": id.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		rows, err := queries.RecordRunMaintenance(ctx, sqlc.RecordRunMaintenanceParams{ID: id, MaintenanceUntil: &until})
		if err != nil {
			return err
		}
		if rows == 0 {
			return errNoChange
		}
		written = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("record the maintenance of run %s: %w", id, mapError(err))
	}
	return written, nil
}

// RecordCancelledStages writes the stages a cancelled run's execution passed (B8), guarded on the
// run being cancelled: no state changes (B62), and a stage the record holds stays. Outside the
// engine it writes its own audit row (INT-001); a run that is not cancelled, or whose stages were
// all known, is no change and writes none. It answers whether it wrote.
func (r *RunRepository) RecordCancelledStages(ctx context.Context, id uuid.UUID, stages model.Stages) (bool, error) {
	written := false
	change := Change{Operation: "recordCancelledStages", Parameters: map[string]string{"id": id.String()}}
	err := r.transactions.write(ctx, change, func(ctx context.Context, queries *sqlc.Queries) error {
		rows, err := queries.RecordCancelledRunStages(ctx, sqlc.RecordCancelledRunStagesParams{
			ID: id, SlotGrantedAt: stages.SlotGranted, CheckoutBeganAt: stages.CheckoutBegan, CheckoutEndedAt: stages.CheckoutEnded,
			CheckoutFiles: stages.CheckoutFiles, CheckoutBytes: stages.CheckoutBytes, SandboxPreparedAt: stages.SandboxPrepared,
			ImageReadyAt: stages.ImageReady, NetworkCreatedAt: stages.NetworkCreated, ContainerCreatedAt: stages.ContainerCreated,
			SandboxCreatedAt: stages.SandboxCreated, CommandStartedAt: stages.CommandStarted, CommandEndedAt: stages.CommandEnded,
			SandboxRemovedAt: stages.SandboxRemoved, LogBytes: stages.LogBytes,
		})
		if err != nil {
			return err
		}
		if rows == 0 {
			return errNoChange
		}
		written = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("record the stages of cancelled run %s: %w", id, mapError(err))
	}
	return written, nil
}

// EndedOnAgentsSince answers every agent's run that ended since a time, the oldest ends first
// (B89), read perPage at a time.
func (r *RunRepository) EndedOnAgentsSince(ctx context.Context, since time.Time, perPage int) ([]model.Run, error) {
	var runs []model.Run
	after, afterID := since, uuid.Nil
	queries := sqlc.New(r.transactions.database(ctx))
	for {
		rows, err := queries.ListAgentRunsEndedSince(ctx, sqlc.ListAgentRunsEndedSinceParams{
			Since: since, AfterEndedAt: after, AfterID: afterID, Maximum: int32(perPage), //nolint:gosec // G115: a page's size
		})
		if err != nil {
			return nil, fmt.Errorf("list the agents' runs ended since %s: %w", since, mapError(err))
		}
		page := make([]*model.Run, 0, len(rows))
		for _, row := range rows {
			run := toRun(row.Run, row.Project, row.FilesPrunedAt)
			page = append(page, run)
			after, afterID = *cmp.Or(run.FinishedAt, run.CancelledAt), run.ID
		}
		if err := withAssignments(ctx, queries, page); err != nil {
			return nil, fmt.Errorf("list the agents' runs ended since %s: %w", since, err)
		}
		for _, run := range page {
			runs = append(runs, *run)
		}
		if len(rows) < perPage {
			return runs, nil
		}
	}
}

// RecordSandbox records the sandbox of agent's assignment of fence as its released names it (B90):
// once; it answers whether it wrote, false for another agent's or fence's, or a second release.
func (r *RunRepository) RecordSandbox(ctx context.Context, assignment, agent uuid.UUID, fence int64, sandbox string) (bool, error) {
	if sandbox == "" {
		return false, nil
	}
	written, err := sqlc.New(r.transactions.database(ctx)).RecordAssignmentSandbox(ctx, sqlc.RecordAssignmentSandboxParams{
		ID: assignment, AgentID: agent, Fence: fence, SandboxID: &sandbox,
	})
	if err != nil {
		return false, fmt.Errorf("record the sandbox of assignment %s: %w", assignment, mapError(err))
	}
	return written > 0, nil
}

// AdoptRunningAssignments gives each running agent run without an assignment its one, from the
// run's own columns, and answers how many: the runs a server of the release before 00041 took
// after the migration, which a rollback and its roll forward leave (00042 runs once). Read
// through the index of the running agent runs, so a start pays for its running runs only.
func (r *RunRepository) AdoptRunningAssignments(ctx context.Context) (int64, error) {
	adopted, err := sqlc.New(r.transactions.database(ctx)).AdoptRunningAssignments(ctx)
	if err != nil {
		return 0, fmt.Errorf("adopt the running runs' assignments: %w", mapError(err))
	}
	return adopted, nil
}

// RunningOfAgent answers the running runs of an agent, oldest first, at most
// model.RunningOfAgentMaximum (B83, B86).
func (r *RunRepository) RunningOfAgent(ctx context.Context, agent uuid.UUID) ([]model.Run, error) {
	var page []*model.Run
	err := r.transactions.atOneMoment(ctx, func(queries *sqlc.Queries) error {
		rows, err := queries.ListRunningOfAgent(ctx, sqlc.ListRunningOfAgentParams{AgentID: &agent, Maximum: model.RunningOfAgentMaximum})
		if err != nil {
			return err
		}
		page = make([]*model.Run, 0, len(rows))
		for _, row := range rows {
			page = append(page, toRun(row.Run, row.Project, row.FilesPrunedAt))
		}
		return withAssignments(ctx, queries, page)
	})
	if err != nil {
		return nil, fmt.Errorf("list the running runs of agent %s: %w", agent, mapError(err))
	}
	runs := make([]model.Run, 0, len(page))
	for _, run := range page {
		runs = append(runs, *run)
	}
	return runs, nil
}

// keyUnits is the units declaration of an answer key as the lookup compares it: nil for a
// command recipe, whose column is null (B130).
func keyUnits(key model.AnswerKey) []byte {
	if key.Units == "" {
		return nil
	}
	return []byte(key.Units)
}
