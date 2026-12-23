package model_test

import (
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func checkRecipe() model.Recipe {
	return model.Recipe{Name: "check", Command: []string{"just", "check"}, Timeout: 10 * time.Minute, Kind: model.RecipeKindCheck}
}

func sortedKeys(fields map[string]string) []string { return slices.Sorted(maps.Keys(fields)) }

func TestNewProjectValidate(t *testing.T) {
	t.Parallel()
	valid := model.NewProject{
		Name: "builder", Image: "ghcr.io/example/sandbox:1", OriginURL: new("https://example.com/builder.git"), Recipes: []model.Recipe{checkRecipe()},
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	}
	testCases := []struct {
		name   string
		change func(project *model.NewProject)
		broken []string
	}{
		{name: "a valid project", change: func(*model.NewProject) {}},
		{name: "a name with a slash", change: func(project *model.NewProject) { project.Name = "a/b" }, broken: []string{"name"}},
		{name: "a name that climbs", change: func(project *model.NewProject) { project.Name = ".." }, broken: []string{"name"}},
		{name: "a name with a dot", change: func(project *model.NewProject) { project.Name = "builder.git" }, broken: []string{"name"}},
		{name: "a name with an underscore", change: func(project *model.NewProject) { project.Name = "a_b" }, broken: []string{"name"}},
		{name: "a reserved name", change: func(project *model.NewProject) { project.Name = "export" }, broken: []string{"name"}},
		{name: "upper case", change: func(project *model.NewProject) { project.Name = "Builder" }, broken: []string{"name"}},
		{name: "no image", change: func(project *model.NewProject) { project.Image = "" }, broken: []string{"image"}},
		{name: "an image with a space", change: func(project *model.NewProject) { project.Image = "a b" }, broken: []string{"image"}},
		{name: "an image that reads as a flag", change: func(project *model.NewProject) { project.Image = "--privileged" }, broken: []string{"image"}},
		{name: "an origin with a credential", change: func(project *model.NewProject) {
			project.OriginURL = new("https://user:secret@example.com/builder.git")
		}, broken: []string{"originUrl"}},
		{name: "an image with NUL", change: func(project *model.NewProject) { project.Image = "sandbox\x00:1" }, broken: []string{"image"}},
		{name: "an argument of invalid UTF-8", change: func(project *model.NewProject) {
			project.Recipes = []model.Recipe{{Name: "check", Command: []string{"go", "test", "\xff"}, Timeout: time.Minute, Kind: model.RecipeKindCheck}}
		}, broken: []string{"recipes[0].command"}},
		{name: "a file origin", change: func(project *model.NewProject) { project.OriginURL = new("file:///etc") }, broken: []string{"originUrl"}},
		{name: "two recipes of one name", change: func(project *model.NewProject) {
			project.Recipes = []model.Recipe{checkRecipe(), checkRecipe()}
		}, broken: []string{"recipes[1].name"}},
		{name: "a broken recipe", change: func(project *model.NewProject) {
			project.Recipes = []model.Recipe{{Name: "Full", Command: []string{""}, Timeout: 1500 * time.Millisecond, Kind: "slow"}}
		}, broken: []string{"recipes[0].command", "recipes[0].kind", "recipes[0].name", "recipes[0].timeoutSeconds"}},
		{name: "a day and a second", change: func(project *model.NewProject) {
			project.Recipes = []model.Recipe{{Name: "full", Command: []string{"go", "test", strings.Repeat("x", 4097)}, Timeout: 24*time.Hour + time.Second, Kind: model.RecipeKindFull}}
		}, broken: []string{"recipes[0].command", "recipes[0].timeoutSeconds"}},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			project := valid
			testCase.change(&project)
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

func TestProjectChangeApply(t *testing.T) {
	t.Parallel()
	current := model.Project{
		ID: uuid.New(), Name: "builder", Image: "sandbox:1", OriginURL: new("https://example.com/a.git"), Recipes: []model.Recipe{checkRecipe()},
		OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
	}

	unchanged, err := model.ProjectChange{Image: new("sandbox:1")}.Apply(current)
	require.NoError(t, err)
	require.True(t, unchanged.SameSettings(current), "the same image changes nothing (INT-003)")

	changed, err := model.ProjectChange{Image: new("sandbox:2"), ClearOriginURL: true, Recipes: []model.Recipe{}}.Apply(current)
	require.NoError(t, err)
	require.False(t, changed.SameSettings(current))
	require.Equal(t, "sandbox:2", changed.Image)
	require.Nil(t, changed.OriginURL)
	require.Empty(t, changed.Recipes)
	require.Equal(t, "sandbox:1", current.Image, "the current project stays as it is")

	moved, err := model.ProjectChange{OriginURL: new("https://example.com/b.git")}.Apply(current)
	require.NoError(t, err)
	require.False(t, moved.SameSettings(current))

	_, err = model.ProjectChange{OriginURL: new("https://example.com/b.git"), ClearOriginURL: true}.Apply(current)
	require.ErrorIs(t, err, model.ErrInvalid)

	recipe, found := current.Recipe("check")
	require.True(t, found)
	require.Equal(t, checkRecipe(), recipe)
	_, found = current.Recipe("full")
	require.False(t, found)
}

func TestNewAPIKeyValidate(t *testing.T) {
	t.Parallel()
	require.NoError(t, model.NewAPIKey{Name: "ci", Role: model.RoleMember}.Validate())
	var validation *model.ValidationError
	require.ErrorAs(t, model.NewAPIKey{Name: strings.Repeat("k", 101), Role: "owner"}.Validate(), &validation)
	require.Equal(t, []string{"name", "role"}, sortedKeys(validation.Fields))
	for _, name := range []string{"c\x00i", "c\xffi"} {
		require.ErrorAs(t, model.NewAPIKey{Name: name, Role: model.RoleMember}.Validate(), &validation, "%q", name)
		require.Equal(t, []string{"name"}, sortedKeys(validation.Fields))
	}
}

func TestCheckRevocation(t *testing.T) {
	t.Parallel()
	admin := model.APIKey{ID: uuid.New(), Role: model.RoleAdmin}
	member := model.APIKey{ID: uuid.New(), Role: model.RoleMember}
	revokedAdmin := model.APIKey{ID: uuid.New(), Role: model.RoleAdmin, RevokedAt: new(time.Now())}
	require.ErrorIs(t, model.CheckRevocation(admin, 1), model.ErrConflict, "the last admin key stays")
	require.NoError(t, model.CheckRevocation(admin, 2))
	require.NoError(t, model.CheckRevocation(member, 1))
	require.NoError(t, model.CheckRevocation(revokedAdmin, 1), "a revoked key is no admin to keep")
	require.True(t, model.Caller{Role: model.RoleAdmin}.IsAdmin())
	require.False(t, model.Caller{Role: model.RoleMember}.IsAdmin())
}

// A project's limit of runs executing at once is 1 to 1000, removed by its clear and never set and
// cleared in one change; its change is audited (B139).
func TestAProjectsRunLimit(t *testing.T) {
	t.Parallel()
	current := model.Project{Image: "sandbox:1"}

	limited, err := model.ProjectChange{MaximumRunning: new(6)}.Apply(current)
	require.NoError(t, err)
	require.Equal(t, new(6), limited.MaximumRunning)
	require.Equal(t, []model.FieldChange{{Field: "maximumRunning", Before: (*int)(nil), After: new(6)}}, limited.Changes(current))

	kept, err := model.ProjectChange{}.Apply(limited)
	require.NoError(t, err)
	require.Empty(t, kept.Changes(limited))

	cleared, err := model.ProjectChange{ClearMaximumRunning: true}.Apply(limited)
	require.NoError(t, err)
	require.Nil(t, cleared.MaximumRunning)

	for _, refused := range []model.ProjectChange{
		{MaximumRunning: new(0)}, {MaximumRunning: new(1001)}, {MaximumRunning: new(2), ClearMaximumRunning: true},
	} {
		_, err := refused.Apply(current)
		require.Error(t, err)
	}
}
