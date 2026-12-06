package model_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func unitsRecipe() model.Recipe {
	return model.Recipe{
		Name: "units", Timeout: 30 * time.Minute, Kind: model.RecipeKindCheck,
		Units: &model.Units{Kind: model.UnitKindGo, Packages: []string{"./..."}, Timeout: 10 * time.Minute},
	}
}

// A recipe carries exactly one of a command and units, and a units declaration holds only what
// B119 allows: the tree still chooses nothing that judges it (B13).
func TestARecipesUnitsAreValidated(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name   string
		change func(recipe *model.Recipe)
		broken []string
	}{
		{name: "valid units", change: func(*model.Recipe) {}},
		{name: "every allowed part", change: func(recipe *model.Recipe) {
			recipe.Units.Packages = []string{".", "./cmd/x", "./internal/..."}
			recipe.Units.Tags, recipe.Units.Flags = []string{"integration", "go1.27"}, model.UnitFlags()
			recipe.Units.Inputs = map[string][]string{"./internal/...": {"testdata/golden/*.json", "docs/api.md"}}
			recipe.Units.Uncached = []string{"./cmd/x"}
		}},
		{name: "both a command and units", change: func(recipe *model.Recipe) { recipe.Command = []string{"just", "check"} }, broken: []string{"recipes[0]"}},
		{name: "neither", change: func(recipe *model.Recipe) { recipe.Units = nil }, broken: []string{"recipes[0].command"}},
		{name: "units of a full recipe", change: func(recipe *model.Recipe) { recipe.Kind = model.RecipeKindFull }, broken: []string{"recipes[0].units"}},
		{name: "another kind", change: func(recipe *model.Recipe) { recipe.Units.Kind = "bun" }, broken: []string{"recipes[0].units.kind"}},
		{name: "no package", change: func(recipe *model.Recipe) { recipe.Units.Packages = nil }, broken: []string{"recipes[0].units.packages"}},
		{name: "a pattern that leaves the tree", change: func(recipe *model.Recipe) { recipe.Units.Packages = []string{"./../x"} }, broken: []string{"recipes[0].units.packages"}},
		{name: "an import path", change: func(recipe *model.Recipe) { recipe.Units.Packages = []string{"example.com/m/..."} }, broken: []string{"recipes[0].units.packages"}},
		{name: "an absolute pattern", change: func(recipe *model.Recipe) { recipe.Units.Packages = []string{"/workspace/..."} }, broken: []string{"recipes[0].units.packages"}},
		{name: "a pattern twice", change: func(recipe *model.Recipe) { recipe.Units.Packages = []string{"./...", "./..."} }, broken: []string{"recipes[0].units.packages"}},
		{name: "a flag outside the list", change: func(recipe *model.Recipe) { recipe.Units.Flags = []string{"-run=TestX"} }, broken: []string{"recipes[0].units.flags"}},
		{name: "a tag with a space", change: func(recipe *model.Recipe) { recipe.Units.Tags = []string{"a b"} }, broken: []string{"recipes[0].units.tags"}},
		{name: "a unit outlasting its run", change: func(recipe *model.Recipe) { recipe.Units.Timeout = time.Hour }, broken: []string{"recipes[0].units.timeoutSeconds"}},
		{name: "an input that climbs", change: func(recipe *model.Recipe) {
			recipe.Units.Inputs = map[string][]string{"./...": {"../secrets"}}
		}, broken: []string{`recipes[0].units.inputs["./..."]`}},
		{name: "an absolute input", change: func(recipe *model.Recipe) {
			recipe.Units.Inputs = map[string][]string{"./...": {"/etc/passwd"}}
		}, broken: []string{`recipes[0].units.inputs["./..."]`}},
		{name: "a directory in another script", change: func(recipe *model.Recipe) { recipe.Units.Packages = []string{"./ä/...", "./v2.1"} }},
		{name: "a pattern with a space", change: func(recipe *model.Recipe) { recipe.Units.Packages = []string{"./a b"} }, broken: []string{"recipes[0].units.packages"}},
		{name: "the race tag", change: func(recipe *model.Recipe) { recipe.Units.Tags = []string{"race"} }, broken: []string{"recipes[0].units.tags"}},
		{name: "inputs in the dialect", change: func(recipe *model.Recipe) {
			recipe.Units.Inputs = map[string][]string{"./...": {"testdata/*.golden", "docs/[ab]?.md", "assets/...", `a\*b`}}
		}},
		{name: "an unclosed bracket", change: func(recipe *model.Recipe) {
			recipe.Units.Inputs = map[string][]string{"./...": {"docs/["}}
		}, broken: []string{`recipes[0].units.inputs["./..."]`}},
		{name: "a trailing escape", change: func(recipe *model.Recipe) {
			recipe.Units.Inputs = map[string][]string{"./...": {`docs\`}}
		}, broken: []string{`recipes[0].units.inputs["./..."]`}},
		{name: "a subtree marker alone", change: func(recipe *model.Recipe) {
			recipe.Units.Inputs = map[string][]string{"./...": {"/..."}}
		}, broken: []string{`recipes[0].units.inputs["./..."]`}},
		{name: "an empty command beside units", change: func(recipe *model.Recipe) { recipe.Command = []string{} }, broken: []string{"recipes[0]"}},
		{name: "over 64 KiB as stored", change: func(recipe *model.Recipe) {
			globs := make([]string, 50)
			for index := range globs {
				globs[index] = fmt.Sprintf("testdata/%03d/%s", index, strings.Repeat("x", 200))
			}
			recipe.Units.Inputs = map[string][]string{}
			for index := range 10 {
				recipe.Units.Inputs[fmt.Sprintf("./p%d", index)] = globs
			}
		}, broken: []string{"recipes[0].units"}},
		{name: "an uncached import path", change: func(recipe *model.Recipe) { recipe.Units.Uncached = []string{"example.com/m"} }, broken: []string{"recipes[0].units.uncached"}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			recipe := unitsRecipe()
			units := *recipe.Units
			recipe.Units = &units
			testCase.change(&recipe)
			project := model.NewProject{Name: "builder", Image: "ghcr.io/example/sandbox:1", Recipes: []model.Recipe{recipe}}
			err := project.Validate()
			if testCase.broken == nil {
				require.NoError(t, err)
				return
			}
			var validation *model.ValidationError
			require.ErrorAs(t, err, &validation)
			require.Equal(t, testCase.broken, sortedKeys(validation.Fields))
		})
	}
}

// The canonical declaration ignores the order of its lists, survives its stored round trip, and
// an unset unit timeout is 600 s or the run's, whichever is shorter.
func TestAUnitsDeclarationHasOneCanonicalForm(t *testing.T) {
	t.Parallel()
	one := model.Units{
		Kind: model.UnitKindGo, Packages: []string{"./b/...", "./a"}, Tags: []string{"y", "x"}, Flags: []string{model.UnitFlagShort, model.UnitFlagRace},
		Timeout: time.Minute, Inputs: map[string][]string{"./b/...": {"z", "y"}, "./a": {"x"}},
	}
	other := model.Units{
		Kind: model.UnitKindGo, Packages: []string{"./a", "./b/..."}, Tags: []string{"x", "y"}, Flags: []string{model.UnitFlagRace, model.UnitFlagShort},
		Timeout: time.Minute, Inputs: map[string][]string{"./a": {"x"}, "./b/...": {"y", "z"}},
	}
	require.Equal(t, one.Canonical(), other.Canonical())
	parsed, err := model.ParseUnits([]byte(one.Canonical()))
	require.NoError(t, err)
	require.Equal(t, one.Canonical(), parsed.Canonical())
	other.Flags = []string{model.UnitFlagRace}
	require.NotEqual(t, one.Canonical(), other.Canonical(), "-short makes another declaration")

	require.Equal(t, 600*time.Second, model.Units{}.WithDefaults(time.Hour).Timeout)
	require.Equal(t, 5*time.Minute, model.Units{}.WithDefaults(5*time.Minute).Timeout)
	require.Equal(t, time.Minute, model.Units{Timeout: time.Minute}.WithDefaults(time.Hour).Timeout)
}

// B74's key holds the units declaration (B130): two unit recipes of one project, or a changed
// declaration, never answer each other, and a command recipe's key holds no units.
func TestTheAnswerKeyHoldsTheUnitsDeclaration(t *testing.T) {
	t.Parallel()
	base := model.Run{Tree: "t", WorkspaceCommit: "c", ImageDigest: "d", ExecutionPolicy: "p", Recipe: unitsRecipe()}
	race := base
	raceRecipe := unitsRecipe()
	raceUnits := *raceRecipe.Units
	raceUnits.Flags = []string{model.UnitFlagRace}
	raceRecipe.Units, raceRecipe.Name = &raceUnits, "units-race"
	race.Recipe = raceRecipe
	require.NotEqual(t, base.AnswerKey(), race.AnswerKey())
	require.NotEqual(t, base.AnswerKey().LockID(), race.AnswerKey().LockID())
	require.Equal(t, base.Recipe.Units.Canonical(), base.AnswerKey().Units)

	command := model.Run{Tree: "t", WorkspaceCommit: "c", ImageDigest: "d", ExecutionPolicy: "p", Recipe: checkRecipe()}
	key := command.AnswerKey()
	require.Empty(t, key.Units)
}
