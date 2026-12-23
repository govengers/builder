package model_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func splitRecipe(parts ...model.Part) model.Recipe {
	return model.Recipe{Name: "check", Kind: model.RecipeKindCheck, Timeout: time.Minute, Parts: parts}
}

func part(name string, shards int) model.Part {
	return model.Part{Name: name, Command: []string{"just", name}, Shards: shards, Timeout: time.Minute}
}

func TestARecipesPartsAreBounded(t *testing.T) {
	t.Parallel()
	project := func(recipe model.Recipe) model.NewProject {
		return model.NewProject{Name: "builder", Image: "example.com/sandbox:1", Recipes: []model.Recipe{recipe}}.WithDefaults()
	}
	defaulted := project(splitRecipe(model.Part{Name: "lint", Command: []string{"just"}}))
	require.NoError(t, defaulted.Validate())
	require.Equal(t, 1, defaulted.Recipes[0].Parts[0].Shards)
	require.Equal(t, time.Minute, defaulted.Recipes[0].Parts[0].Timeout)

	many := make([]model.Part, 33)
	for index := range many {
		many[index] = part("p"+strings.Repeat("x", index), 1)
	}
	for name, recipe := range map[string]model.Recipe{
		"none":            splitRecipe(),
		"too many":        splitRecipe(many...),
		"a name twice":    splitRecipe(part("a", 1), part("a", 1)),
		"a bad name":      splitRecipe(part("A", 1)),
		"33 shards":       splitRecipe(part("a", 33)),
		"65 runs":         splitRecipe(part("a", 32), part("b", 32), part("c", 1)),
		"no command":      splitRecipe(model.Part{Name: "a", Timeout: time.Minute}),
		"command too":     {Name: "check", Kind: model.RecipeKindCheck, Timeout: time.Minute, Command: []string{"just"}, Parts: []model.Part{part("a", 1)}},
		"an odd duration": splitRecipe(model.Part{Name: "a", Command: []string{"just"}, Timeout: time.Millisecond}),
	} {
		require.Error(t, project(recipe).Validate(), name)
	}
}

func TestThePartsDeclarationKeepsItsOrderAndRefusesWhatItDoesNotKnow(t *testing.T) {
	t.Parallel()
	declared := []model.Part{part("test", 2), part("lint", 1)}
	parsed, err := model.ParseParts([]byte(model.CanonicalParts(declared)))
	require.NoError(t, err)
	require.Equal(t, declared, parsed)
	_, err = model.ParseParts([]byte(`[{"name":"a","command":["x"],"shards":1,"timeoutSeconds":1,"after":["b"]}]`))
	require.Error(t, err)
}

func TestTheMergeOfPartsIsRedBeforeErroredBeforeGreen(t *testing.T) {
	t.Parallel()
	ended := func(name string, verdict model.Verdict, code *int) model.Run {
		id, err := uuid.NewV7()
		require.NoError(t, err)
		return model.Run{ID: id, Part: name, State: model.RunStateFinished, Verdict: verdict, ExitCode: code}
	}
	lint, unit := ended("lint", model.VerdictRed, new(2)), ended("unit", model.VerdictRed, new(3))
	unit.Shard = model.Shard{Index: 2, Total: 4}
	lost := ended("e2e", model.VerdictErrored, nil)
	cancelled := model.Run{ID: uuid.New(), Part: "docs", State: model.RunStateCancelled}
	green := ended("vet", model.VerdictGreen, new(0))

	// merged unit first: its exit code; named in declared order
	require.Equal(t, model.Outcome{Verdict: model.VerdictRed, ExitCode: new(3), Summary: "2 of 4 parts red: lint, unit 2/4"},
		model.MergeParts([]model.Run{unit, lost, lint, green}))
	require.Equal(t, model.VerdictErrored, model.MergeParts([]model.Run{green, cancelled}).Verdict)

	// a timeout is named; the split run timed out only when no command failed by itself
	slow := ended("e2e", model.VerdictRed, nil)
	slow.TimedOut = true
	require.Equal(t, model.Outcome{Verdict: model.VerdictRed, TimedOut: true, Summary: "1 of 2 parts red: e2e (timed out)"},
		model.MergeParts([]model.Run{slow, green}))
	mixed := model.MergeParts([]model.Run{slow, lint})
	require.False(t, mixed.TimedOut)
	require.Equal(t, lint.ExitCode, mixed.ExitCode)
	require.Equal(t, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0), Summary: "1 parts green"}, model.MergeParts([]model.Run{green}))
}

func TestOnlyAShardNamesItself(t *testing.T) {
	t.Parallel()
	parent := model.Run{ID: uuid.New(), Recipe: splitRecipe(part("lint", 1), part("unit", 2))}
	runs := parent.PartRuns(strings.Repeat("a", 40))
	require.Len(t, runs, 3)
	require.Empty(t, runs[0].Shard.Variables())
	require.Equal(t, []string{"BUILDER_SHARD_INDEX=2", "BUILDER_SHARD_TOTAL=2"}, runs[2].Shard.Variables())
	require.NotEqual(t, runs[1].AnswerKey().LockID(), runs[2].AnswerKey().LockID())
	require.Equal(t, parent.ID, *runs[0].ParentRun)
}

func TestASplitRunsStagesEndAtItsQueueAndAPartsBeginThere(t *testing.T) {
	t.Parallel()
	second := func(seconds int) *time.Time { return new(time.Unix(int64(seconds), 0)) }
	stages := func(run model.Run) []model.Stage {
		var names []model.Stage
		for _, duration := range run.StageDurations() {
			names = append(names, duration.Stage)
		}
		return names
	}
	split := model.Run{Recipe: splitRecipe(part("lint", 1)), CreatedAt: *second(0), QueuedAt: second(1), StartedAt: second(1), FinishedAt: second(9)}
	require.Equal(t, []model.Stage{model.StageIntake, model.StageTimeToVerdict}, stages(split))
	child := model.Run{ParentRun: new(uuid.New()), CreatedAt: *second(1), QueuedAt: second(1), StartedAt: second(3), FinishedAt: second(5)}
	require.Equal(t, []model.Stage{model.StageStart, model.StageRecord, model.StageTimeToVerdict}, stages(child))
}
