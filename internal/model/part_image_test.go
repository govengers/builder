package model_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A part may name a sandbox image of its own (B135): its runs run on it, the others on the run's.
func TestAPartsRunsRunOnItsImage(t *testing.T) {
	t.Parallel()
	browser := part("journeys", 2)
	browser.Image = "registry.example.com/team/browser:1"
	recipe := splitRecipe(part("lint", 1), browser)

	runs := model.Run{Recipe: recipe, Image: "example.com/sandbox:1"}.PartRuns("")

	require.Len(t, runs, 3)
	require.Equal(t, "example.com/sandbox:1", runs[0].Image)
	require.Equal(t, browser.Image, runs[1].Image)
	require.Equal(t, browser.Image, runs[2].Image)

	parsed, err := model.ParseParts([]byte(model.CanonicalParts(recipe.Parts)))
	require.NoError(t, err)
	require.Equal(t, recipe.Parts, parsed)
	require.NotContains(t, model.CanonicalParts(recipe.Parts[:1]), "image", "a part without one keeps its stored bytes")
}

func TestAPartsImageIsBoundedAsAProjectsIs(t *testing.T) {
	t.Parallel()
	for _, image := range []string{"a b", "--privileged", "sandbox\x00:1"} {
		named := part("lint", 1)
		named.Image = image
		project := model.NewProject{Name: "builder", Image: "example.com/sandbox:1", Recipes: []model.Recipe{splitRecipe(named)}}.WithDefaults()
		require.ErrorContains(t, project.Validate(), "recipes[0].parts[0].image", image)
	}
}
