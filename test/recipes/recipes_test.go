// Package recipes_test holds the division of the project's own check into parts (hack/recipes.json)
// to what `just check-sandbox` runs, so no check gets lost or runs twice.
package recipes_test

import (
	"encoding/json"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
)

// header is a recipe's first line in the justfile: its name, its parameters, its dependencies.
var header = regexp.MustCompile(`(?m)^([a-z][a-z0-9-]*)( [^:=\n]*)?:([^=\n]*)$`)

func TestThePartsOfCheckRunWhatCheckSandboxRuns(t *testing.T) {
	justfile, err := os.ReadFile("../../justfile")
	require.NoError(t, err)
	dependencies := map[string][]string{}
	for _, match := range header.FindAllStringSubmatch(string(justfile), -1) {
		dependencies[match[1]] = strings.Fields(match[3])
	}
	file, err := os.Open("../../hack/recipes.json")
	require.NoError(t, err)
	defer func() { require.NoError(t, file.Close()) }()
	var declared struct {
		Recipes []api.Recipe `json:"recipes"`
	}
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	require.NoError(t, decoder.Decode(&declared))
	recipes := map[string]api.Recipe{}
	for _, recipe := range declared.Recipes {
		recipes[recipe.Name] = recipe
	}

	var parts, checks []string
	for _, part := range recipes["check"].Parts {
		require.Len(t, part.Command, 2, part.Name)
		require.Equal(t, "just", part.Command[0], part.Name)
		name := part.Command[1]
		require.Contains(t, dependencies, name, "part %s runs no recipe of the justfile", part.Name)
		parts = append(parts, name)
		switch name {
		case "part-service", "part-unit": // together the recipe `test`
		case "part-rest":
			checks = append(checks, dependencies[name]...)
		default:
			checks = append(checks, name)
		}
	}
	require.Subset(t, parts, []string{"part-service", "part-unit"})
	require.ElementsMatch(t, slices.Compact(slices.Sorted(slices.Values(parts))), parts, "a part runs twice")
	checks = append(checks, "test")
	require.Equal(t, []string{"just", "vulncheck"}, recipes["vulncheck"].Command)
	checks = append(checks, "vulncheck")
	require.ElementsMatch(t, dependencies["check-sandbox"], checks)
}
