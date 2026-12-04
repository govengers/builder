package model_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func originProject(settings model.OriginSettings) model.NewProject {
	return model.NewProject{
		Name: "builder", Image: "sandbox:1", OriginURL: new("https://example.com/builder.git"),
		Recipes:        []model.Recipe{{Name: "check", Command: []string{"just", "check"}, Timeout: 60e9, Kind: model.RecipeKindCheck}},
		OriginSettings: settings,
	}
}

func TestTheOriginSettingsFollowB110(t *testing.T) {
	main := new("main")
	valid := []model.OriginSettings{
		{DefaultBranch: main},
		{DefaultBranch: main, ProtectedBranches: []string{"main", "release/*"}, WarmRecipes: []string{"check"}},
		{DefaultBranch: new("trunk"), ProtectedBranches: []string{"release/*"}},
	}
	for _, settings := range valid {
		require.NoError(t, originProject(settings).Validate(), settings)
	}
	invalid := map[string]model.OriginSettings{
		"defaultBranch":        {},
		"defaultBranch/name":   {DefaultBranch: new("a..b")},
		"protectedBranches[0]": {DefaultBranch: main, ProtectedBranches: []string{"release/*/*"}},
		"protectedBranches[1]": {DefaultBranch: main, ProtectedBranches: []string{"main", "main"}},
		"warmRecipes":          {DefaultBranch: main, ProtectedBranches: []string{"release/*"}, WarmRecipes: []string{"check"}},
		"warmRecipes[0]":       {DefaultBranch: main, WarmRecipes: []string{"missing"}},
	}
	for field, settings := range invalid {
		err := originProject(settings).Validate()
		var validation *model.ValidationError
		require.ErrorAs(t, err, &validation, field)
		require.Contains(t, validation.Fields, trimmed(field), field)
	}
	tooMany := make([]string, 21)
	for index := range tooMany {
		tooMany[index] = "b" + string(rune('a'+index))
	}
	require.Error(t, originProject(model.OriginSettings{DefaultBranch: main, ProtectedBranches: tooMany}).Validate())
}

// trimmed is the field a case's name stands for: "defaultBranch/name" is a second case of defaultBranch.
func trimmed(field string) string {
	name, _, _ := strings.Cut(field, "/")
	return name
}

func TestAnOriginThatIsNotHTTPSNeedsNoDefaultBranchAndIsNotMirrored(t *testing.T) {
	project := originProject(model.OriginSettings{})
	project.OriginURL = new("ssh://example.com/builder.git")
	require.NoError(t, project.Validate())
	require.False(t, model.Project{OriginURL: project.OriginURL}.Mirrored())
	require.True(t, model.Project{OriginURL: new("https://example.com/x.git")}.Mirrored())

	withoutOrigin := originProject(model.OriginSettings{DefaultBranch: new("main")})
	withoutOrigin.OriginURL = nil
	require.Error(t, withoutOrigin.Validate(), "a default branch only with an origin")
}

func TestTheProtectedPatternsDefaultToTheDefaultBranch(t *testing.T) {
	require.Equal(t, []model.BranchPattern{"main"}, model.Project{OriginSettings: model.OriginSettings{DefaultBranch: new("main")}}.Protected())
	require.Equal(t, []model.BranchPattern{"release/*"},
		model.Project{OriginSettings: model.OriginSettings{DefaultBranch: new("main"), ProtectedBranches: []string{"release/*"}}}.Protected())
	require.Empty(t, model.Project{}.Protected())
}

func TestAChangeRaisesTheGenerationsB110Names(t *testing.T) {
	before := model.Project{
		OriginURL: new("https://example.com/a.git"), OriginSettings: model.OriginSettings{DefaultBranch: new("main")},
		Image: "x", OriginGeneration: 4, OriginURLGeneration: 2,
	}
	cases := map[string]struct {
		change         func(project *model.Project)
		origin, urlGen int64
	}{
		"the image":              {change: func(project *model.Project) { project.Image = "y" }, origin: 4, urlGen: 2},
		"the default branch":     {change: func(project *model.Project) { project.DefaultBranch = new("trunk") }, origin: 5, urlGen: 2},
		"the protected patterns": {change: func(project *model.Project) { project.ProtectedBranches = []string{"release/*"} }, origin: 5, urlGen: 2},
		"the URL":                {change: func(project *model.Project) { project.OriginURL = new("https://example.com/b.git") }, origin: 5, urlGen: 3},
		"the URL removed":        {change: func(project *model.Project) { project.OriginURL = nil }, origin: 5, urlGen: 3},
	}
	for name, test := range cases {
		changed := before
		test.change(&changed)
		raised := changed.WithGenerations(before)
		require.Equal(t, test.origin, raised.OriginGeneration, name)
		require.Equal(t, test.urlGen, raised.OriginURLGeneration, name)
	}
}

func TestAnOlderProjectWithoutADefaultBranchStaysChangeable(t *testing.T) {
	older := model.Project{Image: "x", OriginURL: new("https://example.com/a.git")}

	_, err := model.ProjectChange{Image: new("y")}.Apply(older)
	require.NoError(t, err)
	_, err = model.ProjectChange{OriginURL: new("https://example.com/b.git")}.Apply(older)
	require.ErrorIs(t, err, model.ErrInvalid, "a change of the origin needs the default branch")
}

func TestClearingTheOriginClearsItsSettings(t *testing.T) {
	project := model.Project{
		Image: "x", OriginURL: new("https://example.com/a.git"),
		OriginSettings: model.OriginSettings{DefaultBranch: new("main"), ProtectedBranches: []string{"main"}},
	}

	changed, err := model.ProjectChange{ClearOriginURL: true}.Apply(project)

	require.NoError(t, err)
	require.Nil(t, changed.OriginURL)
	require.Equal(t, model.OriginSettings{}, changed.OriginSettings)
	_, err = model.ProjectChange{ClearOriginURL: true, DefaultBranch: new("main")}.Apply(project)
	require.ErrorIs(t, err, model.ErrInvalid)
	changes := changed.Changes(project)
	fields := make([]string, 0, len(changes))
	for _, change := range changes {
		fields = append(fields, change.Field)
	}
	require.ElementsMatch(t, []string{"originUrl", "defaultBranch", "protectedBranches"}, fields)
}
