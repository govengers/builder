package service

// The reuse of a package's earlier result in units runs (B121, B122). The rule of this file is
// that a unit runs whenever one of its inputs cannot be known: every doubt is a miss.

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/units"
)

// UnitReuse replays stored results of units and stores the executed ones.
type UnitReuse struct {
	results        *repository.UnitResultRepository
	units          *repository.RunUnitRepository
	contradictions prometheus.Counter
	trust          func(ctx context.Context, project uuid.UUID, tree string) (model.Trust, error)
	maximumAge     time.Duration
}

// UnitReuseOptions are the dependencies of a UnitReuse: all are required.
type UnitReuseOptions struct {
	Results *repository.UnitResultRepository
	Units   *repository.RunUnitRepository
	// Registerer and Namespace take the counter of contradictions (B160).
	Registerer prometheus.Registerer
	Namespace  string
	// Trust answers a tree's trust as the project's trust index holds it (B114).
	Trust func(ctx context.Context, project uuid.UUID, tree string) (model.Trust, error)
	// MaximumAge is how old a replayed result may be (B74's bound).
	MaximumAge time.Duration
}

// NewUnitReuse fails on a missing dependency or a counter registered already.
func NewUnitReuse(options *UnitReuseOptions) (*UnitReuse, error) {
	if options == nil || options.Results == nil || options.Units == nil || options.Trust == nil || options.Registerer == nil || options.MaximumAge <= 0 {
		return nil, errors.New("unit reuse: Results, Units, Trust, Registerer and a positive MaximumAge are required")
	}
	contradictions := prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: options.Namespace, Name: "unit_reuse_contradictions_total",
		Help: "Units that ran red under a key that held a green: an input missing from the key, or a flaky test.",
	})
	if err := options.Registerer.Register(contradictions); err != nil {
		return nil, fmt.Errorf("unit reuse: register metrics: %w", err)
	}
	return &UnitReuse{
		results: options.Results, units: options.Units, contradictions: contradictions, trust: options.Trust, maximumAge: options.MaximumAge,
	}, nil
}

// trustOf is the trust a units run is queued with, "" where it cannot be read: such a run reuses
// nothing.
func (r *UnitReuse) trustOf(ctx context.Context, run model.Run) model.Trust {
	if r == nil {
		return ""
	}
	trust, err := r.trust(ctx, run.ProjectID, run.Tree)
	if err != nil {
		wideevent.FromContext(ctx).Err("reuse.trust_error", err)
		return ""
	}
	return trust
}

// runReuse is the reuse of one run's units: its tree, what its recipe declares and its trust.
type runReuse struct {
	*UnitReuse
	run    model.Run
	trust  model.Trust
	layout *units.Layout
	// reusable are the directories whose units may replay: declared and not uncached.
	reusable map[string]bool
	// inputs are the recipe's declared inputs per directory.
	inputs map[string][]string
}

// of answers the run's reuse; an error leaves every unit to run.
func (r *UnitReuse) of(run model.Run, trust model.Trust, layout *units.Layout) (*runReuse, error) {
	declared := run.Recipe.Units
	reuse := &runReuse{UnitReuse: r, run: run, trust: trust, layout: layout, reusable: map[string]bool{}, inputs: map[string][]string{}}
	if len(declared.Reuse) > 0 {
		directories, err := directoriesOf(layout, declared.Reuse)
		if err != nil {
			return nil, err
		}
		for _, directory := range directories {
			reuse.reusable[directory] = true
		}
	}
	for _, pattern := range declared.Uncached {
		directories, err := directoriesOf(layout, []string{pattern})
		if errors.Is(err, units.ErrPattern) {
			continue // it names no package of this tree
		}
		if err != nil {
			return nil, err
		}
		for _, directory := range directories {
			delete(reuse.reusable, directory)
		}
	}
	for pattern, globs := range declared.Inputs {
		directories, err := directoriesOf(layout, []string{pattern})
		if errors.Is(err, units.ErrPattern) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, directory := range directories {
			reuse.inputs[directory] = append(reuse.inputs[directory], globs...)
		}
	}
	return reuse, nil
}

// directoriesOf is the directories patterns select, the root as RunUnit writes it.
func directoriesOf(layout *units.Layout, patterns []string) ([]string, error) {
	directories, err := layout.Candidates(patterns)
	for index, directory := range directories {
		directories[index] = cmp.Or(directory, ".")
	}
	return directories, err
}

// staticKey is the static part of a unit's key (B121), false where the run has not recorded what
// it executes under.
func (r *runReuse) staticKey(unit model.RunUnit) (string, model.UnitKey, bool) {
	if unit.Binary == nil || r.run.ImageDigest == "" || r.run.ExecutionPolicy == "" {
		return "", model.UnitKey{}, false
	}
	declared := r.run.Recipe.Units
	static := units.Static{
		BinarySHA256: hex.EncodeToString(unit.Binary.SHA256[:]), Flags: declared.Flags, Timeout: declared.Timeout,
		ImageDigest: r.run.ImageDigest, Policy: r.run.ExecutionPolicy,
	}.Key()
	key, err := unitKeyOf(static)
	return static, key, err == nil
}

// fullKey is a unit's full key over the paths and variables of an input set.
func (r *runReuse) fullKey(ctx context.Context, unit model.RunUnit, static string, paths, variables []string) (model.UnitKey, error) {
	directory := treeDirectory(unit.Directory)
	closure, err := r.layout.Closure(ctx, directory)
	if err != nil {
		return model.UnitKey{}, err
	}
	entries, err := r.layout.TreePart(ctx, closure.Directories, units.Inputs{Declared: r.inputs[unit.Directory], Extra: paths})
	if err != nil {
		return model.UnitKey{}, err
	}
	job := model.UnitJobEnvironment(unitPlatform(), nil)
	read := map[string]string{}
	for _, name := range variables {
		if value, given := job[name]; given && name != model.RunIDVariable && name != model.AssignmentIDVariable {
			read[name] = value
		}
	}
	return unitKeyOf(units.FullKey(static, entries, read))
}

// treeDirectory is a unit's directory as the tree's layout names it, "" for the root.
func treeDirectory(directory string) string {
	if directory == "." {
		return ""
	}
	return directory
}

// unitKeyOf reads a key as package units writes it, "sha256:<hex>".
func unitKeyOf(written string) (model.UnitKey, error) {
	var key model.UnitKey
	sum, err := hex.DecodeString(strings.TrimPrefix(written, "sha256:"))
	if err != nil || len(sum) != len(key) {
		return key, fmt.Errorf("a unit key %q: %w", written, model.ErrInvalid)
	}
	copy(key[:], sum)
	return key, nil
}

// lookupKey is the full key the next run of a unit would look up, over its static key's newest
// input set; model.ErrNotFound without a set or where the tree part cannot be keyed.
func (r *runReuse) lookupKey(ctx context.Context, unit model.RunUnit) (model.UnitKey, error) {
	static, staticKey, known := r.staticKey(unit)
	if !known {
		return model.UnitKey{}, model.ErrNotFound
	}
	set, err := r.results.NewestInputSet(ctx, r.run.ProjectID, staticKey)
	if err != nil {
		return model.UnitKey{}, err
	}
	full, err := r.fullKey(ctx, unit, static, set.Paths, set.Environment)
	if err != nil {
		wideevent.FromContext(ctx).Err("reuse.key_error", err)
		return model.UnitKey{}, model.ErrNotFound
	}
	return full, nil
}

// fullRunInterval is how long a run that executed every unit of a recipe lets others reuse.
const fullRunInterval = 24 * time.Hour

// replay decides each waiting unit that a stored green answers; the others stay as they are.
// Only a snapshot run reuses: a run of clean trust, or of a trust nobody could read, executes
// every unit, which is what finds an input the key misses (B160). So does a snapshot run while no
// run of its recipe executed every unit within a day; it answers true then, being that run.
func (r *runReuse) replay(ctx context.Context, rows []model.RunUnit) (bool, error) {
	reusable := func(unit model.RunUnit) bool { return unit.State == model.UnitQueued && r.reusable[unit.Directory] }
	if r.run.Fresh || r.trust != model.TrustSnapshot || !slices.ContainsFunc(rows, reusable) {
		return false, nil
	}
	full, err := r.units.HasFullRun(ctx, r.run.ProjectID, r.run.Recipe.Name, fullRunInterval)
	if err != nil || !full {
		return err == nil, err
	}
	for index, unit := range rows {
		if !reusable(unit) {
			continue
		}
		var stored *model.UnitResult
		key, err := r.lookupKey(ctx, unit)
		if err == nil {
			stored, err = r.results.Replay(ctx, r.run.ProjectID, key, r.trust, r.maximumAge)
		}
		if errors.Is(err, model.ErrNotFound) || (err == nil && stored.Outcome != model.VerdictGreen) {
			continue
		}
		if err != nil {
			return false, err
		}
		if rows[index], err = unit.Decided(replayedDecision(stored)); err != nil {
			return false, err
		}
	}
	return false, nil
}

// replayedDecision is a unit's decision from a stored green.
func replayedDecision(stored *model.UnitResult) model.UnitDecision {
	tests := &model.RunUnitTests{Passed: stored.Passed, Skipped: stored.Skipped, Summarised: stored.TestsOmitted > 0}
	for _, test := range stored.Tests {
		tests.Tests = append(tests.Tests, units.TestResult{Name: test.Name, Result: strings.ToUpper(test.Outcome), Elapsed: test.Duration})
	}
	duration := stored.Duration
	return model.UnitDecision{
		Outcome: model.VerdictGreen, Source: model.UnitReplayed, FullKey: stored.FullKey, Duration: &duration, Tests: tests,
		Replayed: &model.ReplayedUnit{Run: stored.Run, Unit: stored.Unit, Attempt: stored.Attempt},
	}
}

// record keeps what an executed unit proved. A green whose evidence and input log are complete is
// stored. A red is never stored: the greens its keys hold are dropped, and where there was one the
// attempt names its run as contradicted (B160). An errored unit says nothing about its inputs. A
// failed store costs a rerun only; a failed drop fails the unit's end, which is tried again.
func (r *runReuse) record(ctx context.Context, unit model.RunUnit, encoded json.RawMessage) error {
	decision := unit.Decision
	if decision == nil {
		return nil
	}
	switch decision.Outcome {
	case model.VerdictRed:
		return r.contradict(ctx, unit, encoded)
	case model.VerdictGreen:
	default:
		return nil
	}
	if !r.reusable[unit.Directory] {
		return nil
	}
	if err := r.store(ctx, unit, encoded); err != nil {
		wideevent.FromContext(ctx).Err("reuse.store_error", err)
	}
	return nil
}

// contradict drops the greens of a red unit's keys: the one the next run would look up and, where
// the execution ended whole, the one of what it read itself. A green that stood under either had
// the same inputs as far as the key says, so an input is missing from it or a test is flaky.
func (r *runReuse) contradict(ctx context.Context, unit model.RunUnit, encoded json.RawMessage) error {
	var keys []model.UnitKey
	switch next, err := r.lookupKey(ctx, unit); {
	case err == nil:
		keys = append(keys, next)
	case !errors.Is(err, model.ErrNotFound):
		return err
	}
	own, err := r.executionOf(ctx, unit, encoded)
	if err != nil {
		wideevent.FromContext(ctx).Err("reuse.key_error", err)
	} else if own != nil && !slices.Contains(keys, own.Result.FullKey) {
		keys = append(keys, own.Result.FullKey)
	}
	for _, key := range keys {
		greens, err := r.results.Drop(ctx, r.run.ProjectID, key)
		if err != nil {
			return err
		}
		if len(greens) == 0 {
			continue
		}
		r.contradictions.Inc()
		wideevent.FromContext(ctx).UUID("reuse.contradicted_run", greens[0]).String("reuse.contradiction", "input missing or test flaky: "+unit.Unit+" "+key.String())
		return r.units.Contradicts(ctx, unit, greens[0])
	}
	return nil
}

// executionOf is what an execution offers the result store, nil where it proves nothing to keep:
// its evidence incomplete, its input log not read whole, or its exit status not its verdict's.
func (r *runReuse) executionOf(ctx context.Context, unit model.RunUnit, encoded json.RawMessage) (*model.UnitExecution, error) {
	results, err := units.DecodeUnitRunResults(encoded)
	if err != nil {
		return nil, nil //nolint:nilerr,nilnil // results that cannot be read prove nothing
	}
	evidence, outcome := results.Evidence, unit.Decision.Outcome
	exit := map[model.Verdict]int{model.VerdictGreen: 0, model.VerdictRed: 1}[outcome]
	static, staticKey, known := r.staticKey(unit)
	if !known || !evidence.Complete || results.InputLog == nil || results.Notice != "" || results.ExitStatus != exit {
		return nil, nil //nolint:nilnil // nothing to keep
	}
	directory := treeDirectory(unit.Directory)
	closure, err := r.layout.Closure(ctx, directory)
	if err != nil {
		return nil, err
	}
	read, err := r.layout.ReadInputLog(ctx, bytes.NewReader(results.InputLog), closure.Directories, directory)
	if err != nil {
		return nil, err // past its bound, malformed, or a path no key can follow
	}
	result := model.UnitResult{
		Project: r.run.ProjectID, Trust: r.trust, Outcome: outcome, Run: r.run.ID, Unit: unit.Unit, Attempt: unit.Attempt,
		Assignment: *unit.Assignment, Passed: evidence.Passed, Skipped: evidence.Skipped,
	}
	if result.FullKey, err = r.fullKey(ctx, unit, static, read.Paths, read.Environment); err != nil {
		return nil, err
	}
	if unit.Decision.Duration != nil {
		result.Duration = *unit.Decision.Duration
	}
	for _, test := range evidence.Tests {
		result.Tests = append(result.Tests, model.UnitTest{Name: test.Name, Outcome: strings.ToLower(test.Result), Duration: test.Elapsed})
	}
	if evidence.Summarised {
		result.TestsOmitted = max(1, evidence.Passed+evidence.Failed+evidence.Skipped-len(evidence.Tests))
	}
	return &model.UnitExecution{
		Result: result, Complete: true,
		Set: model.InputSet{
			Project: r.run.ProjectID, StaticKey: staticKey, Paths: slices.Clone(read.Paths), Environment: slices.Clone(read.Environment),
			Run: r.run.ID, Unit: unit.Unit, Attempt: unit.Attempt,
		},
	}, nil
}

// store writes a green execution under the full key of what it read itself; one whose trust
// nobody could read is a snapshot's.
func (r *runReuse) store(ctx context.Context, unit model.RunUnit, encoded json.RawMessage) error {
	execution, err := r.executionOf(ctx, unit, encoded)
	if err != nil || execution == nil {
		return err
	}
	if execution.Result.Trust != model.TrustClean {
		execution.Result.Trust = model.TrustSnapshot
	}
	_, err = r.results.Store(ctx, *execution)
	return err
}
