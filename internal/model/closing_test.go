package model_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func closing() model.Part {
	return model.Part{Name: model.ClosingPartName, Command: []string{"just", "cover"}, Shards: 1, Timeout: time.Minute, Closing: true}
}

func withOutputs(name string, shards int, outputs ...string) model.Part {
	declared := part(name, shards)
	declared.Outputs = outputs
	return declared
}

// Outputs are clean relative patterns, and the closing part is the last of the parts, one, with
// its own name (B140).
func TestAPartsOutputsAndTheClosingPartAreBounded(t *testing.T) {
	t.Parallel()
	valid := func(recipe model.Recipe) error {
		return model.NewProject{Name: "builder", Image: "example.com/sandbox:1", Recipes: []model.Recipe{recipe}}.WithDefaults().Validate()
	}
	require.NoError(t, valid(splitRecipe(withOutputs("unit", 8, "cover.out", "report/*.xml"), closing())))

	sharded := closing()
	sharded.Shards = 2
	collecting := closing()
	collecting.Outputs = []string{"a"}
	named := closing()
	named.Name = "after"
	for name, parts := range map[string][]model.Part{
		"closing alone":           {closing()},
		"closing not last":        {closing(), part("a", 1)},
		"two closing":             {part("a", 1), closing(), closing()},
		"closing with shards":     {part("a", 1), sharded},
		"closing with outputs":    {part("a", 1), collecting},
		"closing by another name": {part("a", 1), named},
		"its name taken":          {part(model.ClosingPartName, 1)},
		"absolute":                {withOutputs("a", 1, "/etc/passwd")},
		"above":                   {withOutputs("a", 1, "../x")},
		"the workspace":           {withOutputs("a", 1, ".")},
		"empty":                   {withOutputs("a", 1, "")},
		"no pattern":              {withOutputs("a", 1, "x/[")},
		"a slash in a class":      {withOutputs("a", 1, "x[/]y")},
		"twice":                   {withOutputs("a", 1, "x", "x")},
		"too long":                {withOutputs("a", 1, strings.Repeat("x", 1025))},
		"too many":                {withOutputs("a", 1, strings.Split("a b c d e f g h i j k l m n o p q r s t u", " ")...)},
		"65 runs with it":         {part("a", 32), part("b", 32), closing()},
	} {
		require.Error(t, valid(splitRecipe(parts...)), name)
	}
}

// The closing part is kept in the declaration and left out of the runs the parts make; a split run
// holds its parts without it and, once inserted, with it (B136, B140).
func TestTheClosingPartRunsAfterTheDeclaredParts(t *testing.T) {
	t.Parallel()
	declared := []model.Part{withOutputs("unit", 2, "cover.out"), closing()}
	parsed, err := model.ParseParts([]byte(model.CanonicalParts(declared)))
	require.NoError(t, err)
	require.Equal(t, declared, parsed)

	split := model.Run{ID: uuid.New(), Recipe: splitRecipe(declared...)}
	parts := split.PartRuns("abc")
	require.Len(t, parts, 2)
	require.True(t, split.Holds(parts))
	last, found := split.ClosingRun("abc")
	require.True(t, found)
	require.Equal(t, model.ClosingPartName, last.Part)
	require.Equal(t, &split.ID, last.ParentRun)
	require.False(t, split.Holds(append(parts, last)), "the parts have not ended")
	for index := range parts {
		parts[index] = ended(parts[index], model.VerdictGreen)
	}
	require.True(t, split.Holds(append(parts, last)))
	require.False(t, split.Holds(append(parts[:1], last)), "a part is missing")

	_, found = model.Run{Recipe: splitRecipe(part("a", 1))}.ClosingRun("abc")
	require.False(t, found)
}

// A closing part that never started is said, with the first part that stood in its way (B140).
func TestAClosingPartThatDidNotRunIsSaid(t *testing.T) {
	t.Parallel()
	split := model.Run{ID: uuid.New(), Recipe: splitRecipe(part("lint", 1), part("unit", 2), closing())}
	parts := split.PartRuns("abc")
	for index := range parts {
		parts[index].ID = uuid.Must(uuid.NewV7())
		parts[index].State, parts[index].Verdict = model.RunStateFinished, model.VerdictGreen
	}
	parts[2].Verdict = model.VerdictRed
	outcome, line := model.ClosingNotRun(model.Outcome{Verdict: model.VerdictRed, Summary: "1 of 3 parts red: unit 2/2"}, []model.Run{parts[2], parts[0], parts[1]})
	require.Equal(t, "closing not run: unit 2/2 is red; 1 of 3 parts red: unit 2/2", outcome.Summary)
	require.Equal(t, "[builder] closing not run: unit 2/2 is red\n", line)

	parts[1].State, parts[1].Verdict = model.RunStateCancelled, ""
	_, line = model.ClosingNotRun(model.Outcome{}, parts)
	require.Equal(t, "[builder] closing not run: unit 1/2 is cancelled\n", line)
}
