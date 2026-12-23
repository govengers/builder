package controller_test

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// A recipe with units (B119) is stored, read back with a null command and its unit timeout's
// default, refused with B13's 400 when it carries a command too or a flag outside the list, and a
// run of it is refused until the server executes units.
func TestARecipeWithUnits(t *testing.T) {
	t.Parallel()
	application := testapplication.New(t, postgres)
	admin := application.Client(t, testapplication.AdminKey)
	ctx := t.Context()

	request := projectRequest("units")
	request.Recipes = append(request.Recipes, api.Recipe{
		Name: "units", TimeoutSeconds: 1800, Kind: api.RecipeKindCheck,
		Units: &api.RecipeUnits{Kind: api.UnitKindGo, Packages: []string{"./..."}, Flags: []api.UnitFlag{api.UnitFlagRace}, Reuse: []string{"./..."}},
	})
	created, err := admin.CreateProject(ctx, request, nil)
	require.NoError(t, err)
	read, err := admin.GetProjectsItem(ctx, apiclient.ProjectsItemParameters{Name: "units"})
	require.NoError(t, err)
	require.Equal(t, created.Recipes, read.Recipes)
	units := read.Recipes[1]
	require.Nil(t, units.Command)
	require.Equal(t, &api.RecipeUnits{Kind: api.UnitKindGo, Packages: []string{"./..."}, Flags: []api.UnitFlag{api.UnitFlagRace}, TimeoutSeconds: 600, Reuse: []string{"./..."}},
		units.Units, "stored canonically, the unit's timeout at its default")
	require.Nil(t, read.Recipes[0].Units, "a command recipe has none")

	both := projectRequest("both")
	both.Recipes[0].Units = &api.RecipeUnits{Kind: api.UnitKindGo, Packages: []string{"./..."}}
	refusal := requireRefusal(t, func() error { _, err := admin.CreateProject(ctx, both, nil); return err }(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipes[0]")
	emptyCommand := projectRequest("empty-command") // an empty list beside units is a command too, named, not the column's check
	emptyCommand.Recipes[0].Command, emptyCommand.Recipes[0].Units = []string{}, &api.RecipeUnits{Kind: api.UnitKindGo, Packages: []string{"./..."}}
	refusal = requireRefusal(t, func() error { _, err := admin.CreateProject(ctx, emptyCommand, nil); return err }(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipes[0]")
	oversized := projectRequest("oversized")
	globs := make([]string, 50)
	for index := range globs {
		globs[index] = fmt.Sprintf("testdata/%03d/%s", index, strings.Repeat("x", 200))
	}
	inputs := map[string][]string{}
	for index := range 10 {
		inputs[fmt.Sprintf("./p%d", index)] = globs
	}
	oversized.Recipes[0] = api.Recipe{
		Name: "units", TimeoutSeconds: 600, Kind: api.RecipeKindCheck,
		Units: &api.RecipeUnits{Kind: api.UnitKindGo, Packages: []string{"./..."}, Inputs: inputs},
	}
	refusal = requireRefusal(t, func() error { _, err := admin.CreateProject(ctx, oversized, nil); return err }(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipes[0].units", "over 64 KiB as stored, by name, not the column's check")
	flagged := projectRequest("flagged")
	flagged.Recipes[0] = api.Recipe{
		Name: "units", TimeoutSeconds: 600, Kind: api.RecipeKindCheck,
		Units: &api.RecipeUnits{Kind: api.UnitKindGo, Packages: []string{"./..."}, Flags: []api.UnitFlag{"-run=TestX"}},
	}
	refusal = requireRefusal(t, func() error { _, err := admin.CreateProject(ctx, flagged, nil); return err }(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipes[0].units.flags")

	refusal = requireRefusal(t, func() error {
		_, err := admin.RequestRun(ctx, api.RequestRunRequest{Project: "units", Recipe: "units"}, nil)
		return err
	}(), http.StatusBadRequest)
	require.Contains(t, refusal, "recipe")
}
