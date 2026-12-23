package service

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

// A build leaves a waiting unit for each package compiled with tests, a red one for each that
// failed or was not reported, and none for one without tests or excluded (B120).
func TestTheUnitsABuildLeaves(t *testing.T) {
	t.Parallel()
	run := model.Run{ID: uuid.New(), ProjectID: uuid.New(), Recipe: model.Recipe{Name: "test"}}
	plan := units.Plan{Patterns: []string{"./..."}, Candidates: []string{".", "broken", "empty", "excluded", "silent"}}
	binary := 0
	report, err := json.Marshal([]units.ReportEntry{
		{Directory: ".", ImportPath: "example.com/shop", State: units.StateCompiled, Tests: true, Binary: &binary},
		{Directory: "broken", ImportPath: "example.com/shop/broken", State: units.StateFailed, Tests: true},
		{Directory: "empty", ImportPath: "example.com/shop/empty", State: units.StateCompiled},
		{Directory: "excluded", ImportPath: "example.com/shop/excluded", State: units.StateExcluded},
	})
	require.NoError(t, err)

	planned, err := plannedUnits(run, "example.com/shop", plan, units.BuildResults{
		Report: report, Binaries: []units.BuiltBinary{{Index: 0, SHA256: strings.Repeat("a", 64), Bytes: 1}},
		Logs: []units.CompileLog{{Index: 1, Text: []byte("undefined: x")}},
	})

	require.NoError(t, err)
	require.Len(t, planned, 3)
	require.Equal(t, "example.com/shop", planned[0].Unit)
	require.Equal(t, model.UnitQueued, planned[0].State)
	require.Equal(t, byte(0xaa), planned[0].Binary.SHA256[0])
	require.Equal(t, model.UnitCompileFailed, planned[1].Decision.Notice)
	require.Equal(t, "undefined: x", planned[1].Decision.Log)
	require.Equal(t, model.UnitNoReport, planned[2].Decision.Notice)
	require.Equal(t, 4, planned[2].Rank)
}

// The verdict waits for every unit, and red goes before errored (B125).
func TestTheVerdictOfTheUnits(t *testing.T) {
	t.Parallel()
	_, done := unitsOutcome(model.UnitTally{Red: 1, Waiting: 1})
	require.False(t, done)
	for want, tally := range map[model.Verdict]model.UnitTally{
		model.VerdictGreen:   {Green: 1},
		model.VerdictRed:     {Errored: 1, Red: 1},
		model.VerdictErrored: {Green: 1, Errored: 1},
	} {
		outcome, done := unitsOutcome(tally)
		require.True(t, done)
		require.Equal(t, want, outcome.Verdict)
		require.Equal(t, want == model.VerdictGreen, outcome.ExitCode != nil)
	}
}

// A red run of units timed out only when every red one did, as a run of parts (B132).
func TestARunOfUnitsTimedOutOnlyWhenEveryRedOneDid(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		tally    model.UnitTally
		timedOut bool
	}{
		"every red one":                 {model.UnitTally{Red: 2, TimedOut: 2, Green: 1}, true},
		"beside an errored one":         {model.UnitTally{Red: 1, TimedOut: 1, Errored: 1}, true},
		"one plainly red":               {model.UnitTally{Red: 2, TimedOut: 1}, false},
		"none red":                      {model.UnitTally{Green: 1}, false},
		"errored alone is no timed out": {model.UnitTally{Errored: 1}, false},
	} {
		outcome, done := unitsOutcome(test.tally)
		require.True(t, done, name)
		require.Equal(t, test.timedOut, outcome.TimedOut, name)
	}
}

// The summary leaves out every count of zero and says one of a thing in the singular.
func TestTheSummaryOfTheUnits(t *testing.T) {
	t.Parallel()
	for want, tally := range map[string]model.UnitTally{
		"0 units green":                    {},
		"1 unit green":                     {Green: 1},
		"2 units green":                    {Green: 2},
		"1 unit red, 2 green":              {Red: 1, Green: 2},
		"2 units red, 1 errored":           {Red: 2, Errored: 1},
		"1 unit errored, 3 green":          {Errored: 1, Green: 3},
		"2 packages without tests":         {Skipped: model.SkippedPackages{Untested: 2}},
		"1 unit green; 1 package excluded": {Green: 1, Skipped: model.SkippedPackages{Excluded: 1}},
	} {
		outcome, done := unitsOutcome(tally)
		require.True(t, done)
		require.Equal(t, want, outcome.Summary)
	}
}
