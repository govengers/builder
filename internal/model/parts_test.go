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

// A stored declaration is refused whole when one of its parts breaks a rule: a part that would
// make no run must never leave the others to pass without it.
func TestAStoredPartThatBreaksARuleRefusesTheWholeDeclaration(t *testing.T) {
	t.Parallel()
	const good = `{"name":"lint","command":["x"],"shards":1,"timeoutSeconds":1}`
	for name, second := range brokenParts {
		_, err := model.ParseParts([]byte("[" + good + "," + second + "]"))
		require.Error(t, err, name)
	}
	_, err := model.ParseParts([]byte(`null`))
	require.Error(t, err)

	split := model.Run{Recipe: model.Recipe{Parts: []model.Part{{Name: "lint", Shards: 1}, {Name: "test"}}}}
	require.Empty(t, split.PartRuns(""), "never fewer runs than the shards declared")
}

// brokenParts are second parts of a stored declaration that would make it half a declaration.
var brokenParts = map[string]string{
	"no shards":        `{"name":"test","command":["x"],"timeoutSeconds":1}`,
	"null shards":      `{"name":"test","command":["x"],"shards":null,"timeoutSeconds":1}`,
	"no shard":         `{"name":"test","command":["x"],"shards":0,"timeoutSeconds":1}`,
	"negative shards":  `{"name":"test","command":["x"],"shards":-1,"timeoutSeconds":1}`,
	"too many shards":  `{"name":"test","command":["x"],"shards":33,"timeoutSeconds":1}`,
	"an unknown field": `{"name":"test","command":["x"],"shards":1,"timeoutSeconds":1,"after":[]}`,
	"no timeout":       `{"name":"test","command":["x"],"shards":1}`,
	"no command":       `{"name":"test","shards":1,"timeoutSeconds":1}`,
	"a name twice":     `{"name":"lint","command":["x"],"shards":1,"timeoutSeconds":1}`,
	"null":             `null`,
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
		model.MergeParts(model.Run{}, 4, []model.Run{unit, lost, lint, green}))
	require.Equal(t, model.VerdictErrored, model.MergeParts(model.Run{}, 2, []model.Run{green, cancelled}).Verdict)

	// a timeout is named; the split run timed out only when no command failed by itself
	slow := ended("e2e", model.VerdictRed, nil)
	slow.TimedOut = true
	require.Equal(t, model.Outcome{Verdict: model.VerdictRed, TimedOut: true, Summary: "1 of 2 parts red: e2e (timed out)"},
		model.MergeParts(model.Run{}, 2, []model.Run{slow, green}))
	mixed := model.MergeParts(model.Run{}, 2, []model.Run{slow, lint})
	require.False(t, mixed.TimedOut)
	require.Equal(t, lint.ExitCode, mixed.ExitCode)
	require.Equal(t, model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0), Summary: "1 parts green"}, model.MergeParts(model.Run{}, 1, []model.Run{green}))
}

// Green is only ever the answer of exactly the declared parts, above none, all ended (B138).
func TestNoMergeIsGreenWithoutEveryDeclaredPart(t *testing.T) {
	t.Parallel()
	green := model.Run{ID: uuid.New(), Part: "a", State: model.RunStateFinished, Verdict: model.VerdictGreen}
	open := model.Run{ID: uuid.New(), Part: "b", State: model.RunStateRunning}
	for name, merge := range map[string]struct {
		declared int
		parts    []model.Run
	}{
		"none declared, none there": {},
		"none declared, one there":  {declared: 0, parts: []model.Run{green}},
		"one missing":               {declared: 2, parts: []model.Run{green}},
		"one too many":              {declared: 1, parts: []model.Run{green, green}},
		"one still running":         {declared: 2, parts: []model.Run{green, open}},
	} {
		outcome := model.MergeParts(model.Run{}, merge.declared, merge.parts)
		require.Equal(t, model.VerdictErrored, outcome.Verdict, name)
		require.Nil(t, outcome.ExitCode, name)
	}

	split := model.Run{Recipe: splitRecipe()}
	require.False(t, split.Holds(nil), "a declaration that reads as none holds nothing")
	two := model.Run{Recipe: splitRecipe(part("a", 1), part("b", 2))}
	parts := two.PartRuns("")
	require.True(t, two.Holds(parts))
	require.False(t, two.Holds(parts[:2]))
	require.True(t, two.Holds([]model.Run{parts[2], parts[1], parts[0]}), "membership is by part and shard, never by the order of ids")
	require.False(t, two.Holds([]model.Run{parts[0], parts[1], parts[1]}), "a shard twice")
}

// A shard is recorded and answered under a policy of its own, so a server that knows no shards
// never matches its row (B137); every other run's policy stays byte for byte.
func TestOnlyAShardsPolicyIsItsOwn(t *testing.T) {
	t.Parallel()
	policy := "sha256:" + strings.Repeat("a", 64)
	require.Equal(t, policy, model.Shard{}.Policy(policy))
	require.Equal(t, "sha256:c599e55ff335966dc2d5f4e94621439eea754df4fef6786388b3b97305183013", model.Shard{Index: 1, Total: 2}.Policy(policy))
	require.NotEqual(t, model.Shard{Index: 1, Total: 2}.Policy(policy), model.Shard{Index: 2, Total: 2}.Policy(policy))
	require.Empty(t, model.Shard{Index: 1, Total: 2}.Policy(""), "no policy stays none")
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

// The parts of a split run are those of its declaration only with its commands and timeouts.
func TestASplitRunHoldsOnlyTheCommandsItDeclares(t *testing.T) {
	t.Parallel()
	split := model.Run{Recipe: model.Recipe{Parts: []model.Part{{Name: "unit", Command: []string{"just", "unit"}, Shards: 1, Timeout: time.Minute}}}}
	require.True(t, split.Holds(split.PartRuns("")))
	require.False(t, split.PartRuns("")[0].First)
	split.First = true
	require.True(t, split.PartRuns("")[0].First, "a part goes first as its split run does (B174)")
	for name, change := range map[string]func(part *model.Run){
		"another command": func(part *model.Run) { part.Recipe.Command = []string{"just", "integration"} },
		"another timeout": func(part *model.Run) { part.Recipe.Timeout = time.Hour },
	} {
		parts := split.PartRuns("")
		change(&parts[0])
		require.False(t, split.Holds(parts), name)
	}
}
