package service

// What a units run's record holds of its build and how its units make its verdict (B120, B143):
// pure decisions of the planner, which writes them.

import (
	"cmp"
	"encoding/hex"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// plannedUnits are the unit attempts a run's build leaves (B120): one waiting for each package
// compiled with tests, in the plan's order, one decided red for each that failed to compile or was
// not reported, none for a package without tests or excluded by its constraints. The report is
// the job's own word, checked against the plan and against the binaries the agent hashed.
func plannedUnits(run model.Run, modulePath string, plan units.Plan, results units.BuildResults) ([]model.RunUnit, error) {
	binaries, hashes := map[int]bool{}, map[int]string{}
	for _, binary := range results.Binaries {
		binaries[binary.Index], hashes[binary.Index] = true, binary.SHA256
	}
	logs := map[int]units.CompileLog{}
	for _, log := range results.Logs {
		logs[log.Index] = log
	}
	var planned []model.RunUnit
	for index, checked := range units.Check(plan, modulePath, results.Report, binaries) {
		entry := checked.Entry
		if entry != nil && entry.State != units.StateFailed && !entry.Tests {
			continue // compiled without tests, or excluded: nothing to run
		}
		unit := model.NewRunUnit(run, path.Join(modulePath, checked.Candidate), checked.Candidate)
		// The plan's order. B124's rank (failures, changed closures, estimates) comes with the order
		// among projects (W11, after the fleet's routing).
		unit.Rank = index
		var err error
		switch {
		case unit.State == model.UnitDecided: // its names cannot be stored as they are
		case entry == nil:
			unit, err = unit.Decided(model.UnitDecision{Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitNoReport, Summary: units.NoReport})
		case entry.State == units.StateFailed:
			log := logs[index]
			unit, err = unit.Decided(model.UnitDecision{
				Outcome: model.VerdictRed, Source: model.UnitBuild, Notice: model.UnitCompileFailed, Log: string(log.Text), Summary: log.Notice,
			})
		default:
			unit.Binary, err = unitBinary(index, hashes[index])
		}
		if err != nil {
			return nil, fmt.Errorf("unit %s of run %s: %w", checked.Candidate, run.ID, err)
		}
		planned = append(planned, unit)
	}
	return planned, nil
}

// skippedPackages counts the candidates that are no unit (B120), as plannedUnits passes them by.
func skippedPackages(modulePath string, plan units.Plan, results units.BuildResults) model.SkippedPackages {
	binaries := map[int]bool{}
	for _, binary := range results.Binaries {
		binaries[binary.Index] = true
	}
	var skipped model.SkippedPackages
	for _, checked := range units.Check(plan, modulePath, results.Report, binaries) {
		switch entry := checked.Entry; {
		case entry == nil || entry.State == units.StateFailed || entry.Tests:
		case entry.State == units.StateExcluded:
			skipped.Excluded++
		default:
			skipped.Untested++
		}
	}
	return skipped
}

// unitBinary is the binary of a candidate, its hash as the agent sent it.
func unitBinary(index int, hash string) (*model.UnitBinary, error) {
	binary := &model.UnitBinary{Index: index}
	sum, err := hex.DecodeString(hash)
	if err != nil || len(sum) != len(binary.SHA256) {
		return nil, fmt.Errorf("the hash of binary %d is no SHA-256: %w", index, model.ErrInvalid)
	}
	copy(binary.SHA256[:], sum)
	return binary, nil
}

// unitsOutcome is the verdict of a run whose units all ended (B125, no fail-fast): red when any is
// red, else errored when any is errored, else green. A red run timed out only when every red unit
// did (B132). false while one is waiting or held.
func unitsOutcome(tally model.UnitTally) (model.Outcome, bool) {
	if tally.Waiting > 0 {
		return model.Outcome{}, false
	}
	outcome := model.Outcome{Verdict: model.VerdictGreen, Summary: unitsSummary(tally)}
	switch {
	case tally.Red > 0:
		outcome.Verdict, outcome.TimedOut = model.VerdictRed, tally.TimedOut == tally.Red
	case tally.Errored > 0:
		outcome.Verdict = model.VerdictErrored
	}
	exit := 0
	if outcome.Verdict == model.VerdictGreen {
		outcome.ExitCode = &exit
	}
	return outcome, true
}

// unitsSummary says what a run's units came to and which packages are no unit (B120), leaving out
// every count of zero; "0 units green" where there is nothing to say.
func unitsSummary(tally model.UnitTally) string {
	units := countsOf("unit",
		count{tally.Red, "red"}, count{tally.Errored, "errored"}, count{tally.Green, "green"})
	switch {
	case tally.Reused > 0:
		units += fmt.Sprintf(" (%d reused)", tally.Reused)
	case tally.FullOfDay && units != "":
		units += " (full run of the day)"
	}
	packages := countsOf("package",
		count{tally.Skipped.Untested, "without tests"}, count{tally.Skipped.Excluded, "excluded"})
	said := slices.DeleteFunc([]string{units, packages}, func(part string) bool { return part == "" })
	return cmp.Or(strings.Join(said, "; "), "0 units green")
}

// count is how many of something are as is says.
type count struct {
	number int
	is     string
}

// countsOf lists the counts above zero, the first of them naming noun: "1 unit red, 2 green".
func countsOf(noun string, counts ...count) string {
	var listed []string
	for _, counted := range counts {
		switch {
		case counted.number == 0:
			continue
		case len(listed) > 0:
			listed = append(listed, fmt.Sprintf("%d %s", counted.number, counted.is))
		case counted.number == 1:
			listed = append(listed, fmt.Sprintf("1 %s %s", noun, counted.is))
		default:
			listed = append(listed, fmt.Sprintf("%d %ss %s", counted.number, noun, counted.is))
		}
	}
	return strings.Join(listed, ", ")
}
