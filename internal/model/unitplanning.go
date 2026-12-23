package model

// UnitTally counts a run's unit attempts: those still waiting or held, and the decided ones by
// outcome, with the packages its build left no unit of.
type UnitTally struct {
	Waiting, Green, Red, Errored int
	// TimedOut are the red ones a timeout ended (B132).
	TimedOut int
	// Reused are the green ones answered by an earlier result (B122).
	Reused int
	// FullOfDay says the run executed every unit because no run of its recipe had within a day (B160).
	FullOfDay bool
	Skipped   SkippedPackages
}

// SkippedPackages counts the packages of a units run that are no unit (B120): compiled without
// tests, and excluded by their build constraints.
type SkippedPackages struct{ Untested, Excluded int }

// FirstFailure is a run's first red unit (B124): known while the other units still run. Tests are
// its failed tests' names, none where it failed without one.
type FirstFailure struct {
	Unit      string   `json:"unit"`
	Tests     []string `json:"tests"`
	Attempt   int      `json:"attempt"`
	WillRetry bool     `json:"willRetry"`
}

// maximumFailedTests bounds the tests a first failure names.
const maximumFailedTests = 20

// NewFirstFailure is the first failure a red unit makes.
func NewFirstFailure(unit RunUnit) FirstFailure {
	failure := FirstFailure{Unit: unit.Unit, Tests: []string{}, Attempt: unit.Attempt}
	if unit.Decision == nil || unit.Decision.Tests == nil {
		return failure
	}
	for _, test := range unit.Decision.Tests.Tests {
		if test.Result == "FAIL" && len(failure.Tests) < maximumFailedTests {
			failure.Tests = append(failure.Tests, cleanText(test.Name))
		}
	}
	return failure
}
