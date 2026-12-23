package model

// RunUnitCounts are a run's unit attempts counted (B122 to B126). Queued, Running, Green, Red,
// Errored and Cancelled add up to the run's attempts; the last four count notices, which an
// attempt carries beside its outcome.
type RunUnitCounts struct {
	Queued, Running, Green, Red, Errored, Cancelled int
	NotCached, CompileFailed, NoReport, InvalidName int
}

// Add counts number attempts of one state, outcome and notice, outcome and notice empty without
// one.
func (c *RunUnitCounts) Add(state RunUnitState, outcome Verdict, notice UnitNotice, number int) {
	switch {
	case state == UnitQueued:
		c.Queued += number
	case state == UnitAssigned:
		c.Running += number
	case state == UnitCancelled:
		c.Cancelled += number
	case outcome == VerdictGreen:
		c.Green += number
	case outcome == VerdictRed:
		c.Red += number
	case outcome == VerdictErrored:
		c.Errored += number
	}
	switch notice {
	case UnitNotCached:
		c.NotCached += number
	case UnitCompileFailed:
		c.CompileFailed += number
	case UnitNoReport:
		c.NoReport += number
	case UnitInvalidName:
		c.InvalidName += number
	case UnitStoredRed, UnitFlaky: // counted by their outcome alone
	}
}
