package service

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/units"
)

// UnitPlanner is the planning of units runs (W11, B120, B123, B143), a UnitsSource: a run's plan
// from its tree and its recipe copy, a row for every unit its build leaves, the waiting ones
// handed out to agents, and the run's verdict once the last is decided.
type UnitPlanner struct {
	runs    *repository.RunRepository
	units   *repository.RunUnitRepository
	trees   func(project uuid.UUID, tree string) units.Tree
	layouts *units.Layouts
	// reuse is nil where no result is kept or replayed.
	reuse *UnitReuse
	// handing lets one Next hand out at a time: two would read the same waiting units. It is the
	// first lock of the one order in which they are taken: handing, then run rows in the order of
	// their ids (LockAndRead), then assignment and unit rows and the agent's key row, and the
	// dispatch's mutex only for a moment inside.
	handing sync.Mutex
}

var _ UnitsSource = (*UnitPlanner)(nil)

// UnitPlannerOptions are the dependencies of a UnitPlanner: all are required.
type UnitPlannerOptions struct {
	RunRepository     *repository.RunRepository
	RunUnitRepository *repository.RunUnitRepository
	// Trees answers a project's tree from its repository.
	Trees   func(project uuid.UUID, tree string) units.Tree
	Layouts *units.Layouts
	// Reuse keeps and replays units' results (B122); nil runs every unit.
	Reuse *UnitReuse
}

// NewUnitPlanner fails on a missing dependency.
func NewUnitPlanner(options *UnitPlannerOptions) (*UnitPlanner, error) {
	if options == nil || options.RunRepository == nil || options.RunUnitRepository == nil || options.Trees == nil || options.Layouts == nil {
		return nil, errors.New("unit planner: RunRepository, RunUnitRepository, Trees and Layouts are required")
	}
	return &UnitPlanner{runs: options.RunRepository, units: options.RunUnitRepository, trees: options.Trees, layouts: options.Layouts, reuse: options.Reuse}, nil
}

// unitPlatform is the Go environment of every build and unit: the fleet has one architecture,
// linux/amd64, and an agent of another refuses the build.
func unitPlatform() model.GoEnvironment { return model.GoEnvironment{GoArch: "amd64", GoAMD64: "v1"} }

// RunQueued implements UnitsSource, in the queue's transaction: the plan is computed once, a
// run that names nothing to run ends, the packages no plan can name are decided, and the plan's
// hash is recorded, which the build's must answer (B120).
func (p *UnitPlanner) RunQueued(ctx context.Context, run model.Run) error {
	planned, err := p.plan(ctx, run)
	switch {
	case errors.Is(err, units.ErrPattern):
		return p.finish(ctx, run.ID, model.Outcome{Verdict: model.VerdictRed, Summary: model.SummaryLine(err.Error())})
	case errors.Is(err, units.ErrPlanTooLarge):
		return p.finish(ctx, run.ID, model.Errored(model.SummaryLine(err.Error())))
	case err != nil:
		return err
	}
	rows := make([]model.RunUnit, 0, len(planned.invalid))
	for index, candidate := range planned.invalid {
		unit := model.InvalidUnit(run, path.Join(planned.module, candidate), candidate)
		unit.Rank = len(planned.plan.Candidates) + index
		rows = append(rows, unit)
	}
	if err := p.write(ctx, run.ID, rows); err != nil {
		return err
	}
	sum, err := planned.sum()
	if err != nil {
		return err
	}
	if err := p.runs.SetPlan(ctx, run.ID, sum, p.reuse.trustOf(ctx, run)); err != nil {
		return err
	}
	if len(planned.plan.Candidates) == 0 {
		return p.conclude(ctx, run)
	}
	return nil
}

// BuildOf implements UnitsSource. A run whose plan is no longer the one checked at its queue
// ends errored here, never built by another.
func (p *UnitPlanner) BuildOf(ctx context.Context, run model.Run) (protocol.BuildAssignment, error) {
	planned, changed, err := p.checkedPlan(ctx, run)
	if err != nil {
		return protocol.BuildAssignment{}, err
	}
	if changed != "" {
		return protocol.BuildAssignment{}, p.ended(ctx, run.ID, changed)
	}
	return protocol.BuildAssignment{Plan: planned.plan, Environment: unitPlatform()}, nil
}

// checkedPlan is the run's plan as it is now, and the summary that ends the run where it is not the
// one checked at its queue: a build is neither sent nor read under another plan (B120).
func (p *UnitPlanner) checkedPlan(ctx context.Context, run model.Run) (runPlan, string, error) {
	planned, err := p.plan(ctx, run)
	if errors.Is(err, units.ErrPattern) || errors.Is(err, units.ErrPlanTooLarge) {
		return runPlan{}, model.SummaryPlanChanged + ": " + err.Error(), nil
	}
	if err != nil {
		return runPlan{}, "", err
	}
	sum, err := planned.sum()
	if err != nil {
		return runPlan{}, "", err
	}
	checked, err := p.runs.Plan(ctx, run.ID)
	if err != nil {
		return runPlan{}, "", err
	}
	if !bytes.Equal(checked, sum) {
		return runPlan{}, model.SummaryPlanChanged, nil
	}
	return planned, "", nil
}

// ended finishes a run errored instead of building it, and answers ErrRunEnded.
func (p *UnitPlanner) ended(ctx context.Context, run uuid.UUID, summary string) error {
	if err := p.finish(ctx, run, model.Errored(model.SummaryLine(summary))); err != nil {
		return err
	}
	return ErrRunEnded
}

// runPlan is what a run's tree and recipe copy make of its plan: the plan of the packages a build
// can name, the main module's path, and the packages it cannot.
type runPlan struct {
	plan    units.Plan
	module  string
	invalid []string
}

// sum is the plan's hash, as the run records it.
func (p runPlan) sum() ([]byte, error) {
	encoded, err := json.Marshal(struct {
		Plan    units.Plan
		Module  string
		Invalid []string
	}{p.plan, p.module, p.invalid})
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(encoded)
	return sum[:], nil
}

// plan is the run's plan, a pure function of its tree and recipe copy.
func (p *UnitPlanner) plan(ctx context.Context, run model.Run) (runPlan, error) {
	if !run.IsUnits() {
		return runPlan{}, fmt.Errorf("run %s has no units: %w", run.ID, model.ErrInvalid)
	}
	declared := run.Recipe.Units
	layout, err := p.layouts.Read(ctx, run.ProjectID.String(), p.trees(run.ProjectID, run.Tree))
	if err != nil {
		return runPlan{}, err
	}
	candidates, err := layout.Candidates(declared.Packages)
	if err != nil {
		return runPlan{}, err
	}
	planned := runPlan{
		plan:   units.Plan{Patterns: declared.Packages, Tags: declared.Tags, Race: slices.Contains(declared.Flags, "-race")},
		module: layout.ModulePath(),
	}
	for _, candidate := range candidates {
		candidate = cmp.Or(candidate, ".")
		if units.ValidCandidate(candidate) {
			planned.plan.Candidates = append(planned.plan.Candidates, candidate)
		} else {
			planned.invalid = append(planned.invalid, candidate)
		}
	}
	count := len(planned.plan.Candidates)
	if count > units.MaximumCandidates {
		return runPlan{}, fmt.Errorf("%w: the run selects %d packages, more than a build's %d", units.ErrPlanTooLarge, count, units.MaximumCandidates)
	}
	if count == 0 {
		return planned, nil // every package it selects is decided without a build
	}
	return planned, planned.plan.Validate()
}

// Decided implements UnitsSource, in the transaction of the assignment's end. The run's row is
// locked already, before the assignment's (B143): of two last units deciding at once, the second
// sees the first.
func (p *UnitPlanner) Decided(ctx context.Context, ended model.Assignment, results json.RawMessage) error {
	run, err := p.runs.ByID(ctx, ended.Run)
	if err != nil {
		return err
	}
	if ended.Kind == model.AssignmentKindBuild {
		if run.State != model.RunStateRunning {
			return nil
		}
		return p.built(ctx, *run, ended, results)
	}
	if err := p.decideUnit(ctx, *run, ended, results); err != nil {
		return err
	}
	return p.conclude(ctx, *run)
}

// built writes what the run's build leaves, or ends the run whose build failed.
func (p *UnitPlanner) built(ctx context.Context, run model.Run, build model.Assignment, encoded json.RawMessage) error {
	if build.State == model.AssignmentStateFinished && build.Outcome.TimedOut {
		return p.finish(ctx, run.ID, build.Outcome) // red, as a command over its limit (B63, B120)
	}
	if build.State != model.AssignmentStateFinished || build.Outcome.Verdict != model.VerdictGreen {
		return p.finish(ctx, run.ID, model.Errored(model.SummaryLine("the build failed: "+build.Outcome.Summary)))
	}
	results, err := units.DecodeBuildResults(encoded)
	if err != nil {
		return p.finish(ctx, run.ID, model.Errored("the build's results cannot be read"))
	}
	planned, changed, err := p.checkedPlan(ctx, run)
	if err != nil {
		return err
	}
	if changed != "" {
		return p.finish(ctx, run.ID, model.Errored(model.SummaryLine(changed)))
	}
	rows, err := plannedUnits(run, planned.module, planned.plan, results)
	if err != nil {
		return err
	}
	if err := p.runs.SetSkippedPackages(ctx, run.ID, skippedPackages(planned.module, planned.plan, results)); err != nil {
		return err
	}
	names := make([]string, len(rows))
	for index, row := range rows {
		names[index] = row.Unit
	}
	histories, err := p.units.Histories(ctx, run, names)
	if err != nil {
		return err
	}
	rankUnits(rows, histories)
	if err := p.replay(ctx, run, rows); err != nil {
		return err
	}
	if err := p.write(ctx, run.ID, rows); err != nil {
		return err
	}
	return p.conclude(ctx, run)
}

// replay decides the units an earlier result answers, and records a run that executes all as its
// recipe's full run of the day.
func (p *UnitPlanner) replay(ctx context.Context, run model.Run, rows []model.RunUnit) error {
	return p.withReuse(ctx, run, func(reuse *runReuse) error {
		fullOfDay, err := reuse.replay(ctx, rows)
		if err != nil || !fullOfDay {
			return err
		}
		return p.runs.SetFullOfDay(ctx, run.ID)
	})
}

// write inserts a run's unit attempts, its first failure with them if one is decided red.
func (p *UnitPlanner) write(ctx context.Context, run uuid.UUID, rows []model.RunUnit) error {
	if err := p.units.Insert(ctx, rows); err != nil {
		return err
	}
	for _, unit := range rows {
		if unit.Decision != nil && unit.Decision.Outcome == model.VerdictRed {
			return p.runs.SetFirstFailure(ctx, run, model.NewFirstFailure(unit))
		}
	}
	return nil
}

// decideUnit moves the unit the ended assignment held: cancelled with its run, waiting again
// after its agent was lost, else decided by what the agent reported.
func (p *UnitPlanner) decideUnit(ctx context.Context, run model.Run, ended model.Assignment, results json.RawMessage) error {
	held, err := p.units.ByAssignment(ctx, ended.ID)
	if err != nil {
		return err
	}
	moved, err := p.units.Move(ctx, held.Run, held.Unit, held.Attempt, func(unit model.RunUnit) (model.RunUnit, error) {
		switch {
		case run.State != model.RunStateRunning:
			return unit.Cancelled()
		case ended.State == model.AssignmentStateGivenUp && lostAgent(ended.Outcome.Summary):
			return unit.AgentLost(ended.ID)
		}
		return unit.Executed(ended.ID, unitDecision(ended, results))
	})
	if err != nil || moved.Decision == nil {
		return err
	}
	if moved.Decision.Source == model.UnitExecuted { // a red one its backstop gave up too
		record := func(reuse *runReuse) error { return reuse.record(ctx, *moved, results) }
		if err := p.withReuse(ctx, run, record); err != nil {
			return err
		}
	}
	if moved.Decision.Outcome != model.VerdictRed {
		return nil
	}
	return p.runs.SetFirstFailure(ctx, run.ID, model.NewFirstFailure(*moved))
}

// withReuse does with the run's reuse what work says, nothing where nothing is kept or replayed for
// it: without a UnitReuse, and where its recipe's patterns cannot be read, which leaves every unit
// to run.
func (p *UnitPlanner) withReuse(ctx context.Context, run model.Run, work func(*runReuse) error) error {
	if p.reuse == nil {
		return nil
	}
	trust, err := p.runs.Trust(ctx, run.ID)
	if err != nil {
		return err
	}
	layout, err := p.layouts.Read(ctx, run.ProjectID.String(), p.trees(run.ProjectID, run.Tree))
	if err != nil {
		return err
	}
	reuse, err := p.reuse.of(run, trust, layout)
	if err != nil {
		wideevent.FromContext(ctx).Err("reuse.declaration_error", err)
		return nil
	}
	return work(reuse)
}

// lostAgent says whether a give-up's summary is a lost agent's: past its grace, or its key
// revoked. An agent that restarted ends its unit errored (B125).
func lostAgent(summary string) bool {
	return summary == model.SummaryLostAgent || summary == model.SummaryAgentRevoked
}

// summaryNotGreen ends a unit whose agent reports it green without results that say so.
const summaryNotGreen = "the unit's results do not say that it passed"

// unitDecision is what an ended assignment decides of its unit: its outcome, its command's time,
// and its tests where its results can be read. Green needs results that are valid and exited 0.
func unitDecision(ended model.Assignment, encoded json.RawMessage) model.UnitDecision {
	decision := model.UnitDecision{Outcome: ended.Outcome.Verdict, Summary: ended.Outcome.Summary}
	if taken, reported := ended.AgentStages[model.StageCommand]; reported {
		decision.Duration = &taken
	}
	results, err := units.DecodeUnitRunResults(encoded)
	if decision.Outcome == model.VerdictGreen && (err != nil || results.ExitStatus != 0) {
		decision.Outcome, decision.Summary = model.VerdictErrored, summaryNotGreen
	}
	if err != nil {
		return decision
	}
	if results.Notice != "" {
		decision.Notice = model.UnitNotCached
	}
	evidence := results.Evidence
	decision.Tests = &model.RunUnitTests{
		Tests: evidence.Tests, Passed: evidence.Passed, Failed: evidence.Failed, Skipped: evidence.Skipped, Summarised: evidence.Summarised,
	}
	return decision
}

// conclude finishes the run with its units' verdict once none waits or is held.
func (p *UnitPlanner) conclude(ctx context.Context, run model.Run) error {
	if run.State != model.RunStateRunning && run.State != model.RunStateQueued {
		return nil
	}
	tally, err := p.units.Tally(ctx, run.ID)
	if err != nil {
		return err
	}
	outcome, done := unitsOutcome(tally)
	if !done {
		return nil
	}
	return p.finish(ctx, run.ID, outcome)
}

func (p *UnitPlanner) finish(ctx context.Context, run uuid.UUID, outcome model.Outcome) error {
	_, err := p.runs.Move(ctx, run, "finishUnitsRun", func(current model.Run) (model.Run, error) { return current.Finished(outcome) })
	return err
}

// queuedUnitsPage is how many waiting units Next reads at once.
const queuedUnitsPage = 100

// Waiting implements UnitsSource.
func (p *UnitPlanner) Waiting(ctx context.Context, runs []uuid.UUID) ([]model.WaitingUnits, error) {
	return p.units.Waiting(ctx, runs)
}

// Next implements UnitsSource for any agent: of each project of quota the waiting units of its
// running runs among may, the oldest run first, a red one as if redRunPenalty younger, each run's
// units in their rank (B124), each held by the assignment create makes, in one transaction.
//
// The rows of the runs handed out of are locked until that transaction ends: at most as many as
// quota has slots, however many runs wait, since each chosen run has a unit waiting; and no longer
// than the dispatch gives one attempt (the deadline of ctx).
func (p *UnitPlanner) Next(
	ctx context.Context, _ uuid.UUID, may map[uuid.UUID]bool, quota map[uuid.UUID]int,
	create func(ctx context.Context, next NewAssignment) (model.Assignment, error),
) error {
	p.handing.Lock()
	defer p.handing.Unlock()
	if len(quota) == 0 || len(may) == 0 {
		return nil
	}
	return p.runs.InOneTransaction(ctx, "assignUnits", func(ctx context.Context) error {
		order, err := p.units.ToHandOut(ctx, slices.Collect(maps.Keys(may)), quota, redRunPenalty)
		if err != nil || len(order) == 0 {
			return err
		}
		// All at once, in the order of their ids: a cancel or an end comes before or after the
		// whole hand-out.
		locked, err := p.runs.LockAndRead(ctx, order)
		if err != nil {
			return err
		}
		return p.holdRuns(ctx, order, runsByID(locked), maps.Clone(quota), create)
	})
}

// holdRuns holds the waiting units of the locked runs in order; left is the free slots per project.
func (p *UnitPlanner) holdRuns(
	ctx context.Context, order []uuid.UUID, runs map[uuid.UUID]model.Run, left map[uuid.UUID]int,
	create func(context.Context, NewAssignment) (model.Assignment, error),
) error {
	for _, id := range order {
		run, found := runs[id]
		if !found || run.State != model.RunStateRunning || run.Assignment == nil || left[run.ProjectID] <= 0 {
			continue
		}
		held, err := p.holdRun(ctx, run, left[run.ProjectID], create)
		if err != nil {
			return err
		}
		left[run.ProjectID] -= held
	}
	return nil
}

// holdRun holds up to free of the run's waiting units, and answers how many.
func (p *UnitPlanner) holdRun(
	ctx context.Context, run model.Run, free int, create func(context.Context, NewAssignment) (model.Assignment, error),
) (int, error) {
	held := 0
	var after *model.RunUnit
	for held < free {
		waiting, err := p.units.Queued(ctx, run.ID, after, queuedUnitsPage)
		if err != nil {
			return held, err
		}
		for _, unit := range waiting {
			if held == free {
				return held, nil
			}
			if unit.Binary == nil {
				continue
			}
			switch err := p.hold(ctx, run, unit, create); {
			case errors.Is(err, ErrAgentUnfit):
				return held, nil // it is the run that does not fit, not this unit
			case err != nil:
				return held, err
			default:
				held++
			}
		}
		if len(waiting) < queuedUnitsPage {
			break
		}
		after = &waiting[len(waiting)-1]
	}
	return held, nil
}

// Unserved implements UnitsSource.
func (p *UnitPlanner) Unserved(ctx context.Context, id uuid.UUID, still func(model.Run) (string, bool)) error {
	p.handing.Lock()
	defer p.handing.Unlock()
	return p.runs.InOneTransaction(ctx, "endUnservedRun", func(ctx context.Context) error {
		runs, err := p.runs.LockAndRead(ctx, []uuid.UUID{id})
		if err != nil || len(runs) == 0 || runs[0].State != model.RunStateRunning {
			return err
		}
		waiting, err := p.units.Queued(ctx, id, nil, 1)
		if err != nil || len(waiting) == 0 { // being built, or all decided
			return err
		}
		if assigned, err := p.units.Assigned(ctx, id); err != nil || assigned {
			return err
		}
		summary, unserved := still(runs[0])
		if !unserved { // an agent came
			return nil
		}
		if _, err := p.units.CancelQueued(ctx, id); err != nil {
			return err
		}
		return p.finish(ctx, id, model.Errored(summary))
	})
}

// hold makes the unit's assignment and moves the unit to it.
func (p *UnitPlanner) hold(
	ctx context.Context, run model.Run, unit model.RunUnit, create func(context.Context, NewAssignment) (model.Assignment, error),
) error {
	declared := run.Recipe.Units
	var retake uuid.UUID
	if unit.Assignment != nil { // it waits again: the assignment it keeps is taken again
		retake = *unit.Assignment
	}
	assignment, err := create(ctx, NewAssignment{Of: run, Retake: retake, Run: run.ID, Unit: unit.Unit, Attempt: unit.Attempt, Payload: protocol.UnitAssignment{
		Build:     run.Assignment.ID,
		Binary:    protocol.UnitBinary{Index: unit.Binary.Index, SHA256: hex.EncodeToString(unit.Binary.SHA256[:])},
		Directory: path.Clean(unit.Directory), Flags: slices.DeleteFunc(slices.Clone(declared.Flags), func(flag string) bool { return flag == "-race" }),
		TimeoutSeconds: int64(declared.Timeout / time.Second), Environment: unitPlatform(),
	}})
	if err != nil {
		return err
	}
	_, err = p.units.Move(ctx, unit.Run, unit.Unit, unit.Attempt, func(current model.RunUnit) (model.RunUnit, error) {
		return current.Assigned(assignment.ID)
	})
	return err
}

// RunCancelled implements UnitsSource, in the cancel's transaction: the waiting units are
// cancelled with their run; a held one as its assignment is given up.
func (p *UnitPlanner) RunCancelled(ctx context.Context, run model.Run) error {
	_, err := p.units.CancelQueued(ctx, run.ID)
	return err
}
