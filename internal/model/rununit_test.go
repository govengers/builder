package model_test

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/units"
)

func unitsRun() model.Run {
	return model.Run{ID: uuid.New(), ProjectID: uuid.New(), Recipe: model.Recipe{Name: "test"}}
}

// A unit is written waiting; one whose names the database cannot store is decided red at once
// under their quoted form, which stays apart from every other name and inside the column's bound.
func TestAUnitWithNamesTheDatabaseCannotStoreIsDecidedRed(t *testing.T) {
	t.Parallel()
	long := "example.com/" + strings.Repeat("\xff", 2000)
	cases := map[string]struct{ unit, directory, stored string }{
		"a NUL in the directory":      {"example.com/a", "a\x00b", `"example.com/a"`},
		"a name that is no UTF-8":     {"example.com/\xff", "a", `"example.com/\xff"`},
		"a long one that is no UTF-8": {long, "a", ""},
		"an import path too long":     {"example.com/" + strings.Repeat("a", 3000), "a", ""},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			unit := model.NewRunUnit(unitsRun(), test.unit, test.directory)

			require.Equal(t, model.UnitDecided, unit.State)
			require.Equal(t, model.VerdictRed, unit.Decision.Outcome)
			require.Equal(t, model.UnitBuild, unit.Decision.Source)
			require.Equal(t, model.UnitInvalidName, unit.Decision.Notice)
			require.True(t, utf8.ValidString(unit.Unit))
			require.NotContains(t, unit.Directory, "\x00")
			require.LessOrEqual(t, len(unit.Unit), 2048)
			if test.stored != "" {
				require.Equal(t, test.stored, unit.Unit)
			}
		})
	}
	other := model.NewRunUnit(unitsRun(), long+"x", "a")
	require.NotEqual(t, model.NewRunUnit(unitsRun(), long, "a").Unit, other.Unit)

	unit := model.NewRunUnit(unitsRun(), "example.com/a", ".")
	require.Equal(t, model.UnitQueued, unit.State)
	require.Nil(t, unit.Decision)
	require.Equal(t, 1, unit.Attempt)
}

// A held unit is finished and lost only by the assignment that holds it, waits again twice and
// is errored at the third loss; a decided or cancelled unit takes no move.
func TestTheMovesOfAUnit(t *testing.T) {
	t.Parallel()
	assignment := uuid.New()
	unit := model.NewRunUnit(unitsRun(), "example.com/a", "a")
	green := model.UnitDecision{Outcome: model.VerdictGreen}

	_, err := unit.Executed(assignment, green)
	require.ErrorIs(t, err, model.ErrConflict)

	for requeue := 1; requeue <= model.MaximumUnitRequeues; requeue++ {
		held, err := unit.Assigned(assignment)
		require.NoError(t, err)
		_, err = held.AgentLost(uuid.New())
		require.ErrorIs(t, err, model.ErrConflict)
		_, err = held.Decided(model.UnitDecision{Outcome: model.VerdictRed, Source: model.UnitBuild})
		require.ErrorIs(t, err, model.ErrConflict)

		unit, err = held.AgentLost(assignment)
		require.NoError(t, err)
		require.Equal(t, model.UnitQueued, unit.State)
		require.Equal(t, requeue, unit.Requeues)
		require.Equal(t, &assignment, unit.Assignment)
	}

	held, err := unit.Assigned(assignment)
	require.NoError(t, err)
	lost, err := held.AgentLost(assignment)
	require.NoError(t, err)
	require.Equal(t, model.UnitDecided, lost.State)
	require.Equal(t, model.VerdictErrored, lost.Decision.Outcome)
	require.Equal(t, model.SummaryLostAgent, lost.Decision.Summary)

	cancelled, err := unit.Cancelled()
	require.NoError(t, err)
	for name, final := range map[string]model.RunUnit{"decided": lost, "cancelled": cancelled} {
		_, err := final.Cancelled()
		require.ErrorIs(t, err, model.ErrConflict, name)
		_, err = final.Assigned(assignment)
		require.ErrorIs(t, err, model.ErrConflict, name)
		_, err = final.Executed(assignment, green)
		require.ErrorIs(t, err, model.ErrConflict, name)
	}
}

// A decision's text is made storable and its parts are checked.
func TestADecisionIsCheckedAndItsTextMadeStorable(t *testing.T) {
	t.Parallel()
	unit := model.NewRunUnit(unitsRun(), "example.com/a", "a")

	for name, decision := range map[string]model.UnitDecision{
		"no outcome":                 {Source: model.UnitBuild},
		"no source":                  {Outcome: model.VerdictRed},
		"a replay of nothing":        {Outcome: model.VerdictGreen, Source: model.UnitReplayed},
		"a replayed unit not replay": {Outcome: model.VerdictGreen, Source: model.UnitBuild, Replayed: &model.ReplayedUnit{}},
	} {
		_, err := unit.Decided(decision)
		require.ErrorIs(t, err, model.ErrInvalid, name)
	}

	given := &model.RunUnitTests{Tests: []units.TestResult{{Name: "Test/a\x00b\xff", Result: "PASS"}}, Passed: 1}
	decided, err := unit.Decided(model.UnitDecision{
		Outcome: model.VerdictRed, Source: model.UnitBuild, Log: "bad\x00 \xff\nline", Summary: "first\nsecond", Tests: given,
	})

	require.NoError(t, err)
	require.Equal(t, "bad �\nline", decided.Decision.Log)
	require.Equal(t, "first", decided.Decision.Summary)
	require.Equal(t, "Test/ab�", decided.Decision.Tests.Tests[0].Name)
	require.Equal(t, "Test/a\x00b\xff", given.Tests[0].Name, "the caller's tests stay")
}
