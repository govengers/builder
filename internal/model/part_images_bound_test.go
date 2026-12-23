package model_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestAProjectNamesAtMostEightImages(t *testing.T) {
	t.Parallel()
	project := func(others int) model.NewProject {
		parts := []model.Part{part("own", 1)}
		for index := range others {
			named := part("p"+strconv.Itoa(index), 1)
			named.Image = "example.com/image:" + strconv.Itoa(index)
			parts = append(parts, named)
		}
		again := part("again", 1)
		again.Image = "example.com/sandbox:1" // the project's own is counted once
		return model.NewProject{Name: "builder", Image: "example.com/sandbox:1", Recipes: []model.Recipe{splitRecipe(append(parts, again)...)}}.WithDefaults()
	}

	require.NoError(t, project(model.MaximumImages-1).Validate())
	var refused *model.ValidationError
	require.ErrorAs(t, project(model.MaximumImages).Validate(), &refused)
	require.Contains(t, refused.Fields["recipes"], "at most 8 different images")
}
