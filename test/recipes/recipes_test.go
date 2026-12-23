// Package recipes_test holds the division of the project's own check into parts (hack/recipes.json)
// to what `just check-sandbox` runs, so no check gets lost or runs twice.
package recipes_test

import (
	"encoding/json"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/pkg/api"
)

// header is a recipe's first line in the justfile: its name, its parameters, its dependencies.
var header = regexp.MustCompile(`(?m)^([a-z][a-z0-9-]*)( [^:=\n]*)?:([^=\n]*)$`)

// sideBySide is the list of the recipes part-rest runs side by side.
var sideBySide = regexp.MustCompile(`(?m)^side_by_side := "([^"]*)"$`)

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
			beside := sideBySide.FindSubmatch(justfile)
			require.NotNil(t, beside, "part-rest's recipes side by side")
			require.Contains(t, string(justfile), "hack/side-by-side.sh {{side_by_side}}")
			checks = append(checks, strings.Fields(string(beside[1]))...)
		case "ui-e2e-all": // not in check-sandbox: it needs the browser image
			require.Equal(t, "builder-browser:playwright-"+lockedPlaywright(t), part.Image,
				"the browser image's tag names the Chromium of ui/bun.lock: change it with the lock file")
			require.Zero(t, part.Shards, "every shard would run all journeys")
		default:
			checks = append(checks, name)
		}
	}
	require.Subset(t, parts, []string{"part-service", "part-unit", "ui-e2e-all"})
	require.ElementsMatch(t, slices.Compact(slices.Sorted(slices.Values(parts))), parts, "a part runs twice")
	checks = append(checks, "test")
	require.Equal(t, []string{"just", "vulncheck"}, recipes["vulncheck"].Command)
	checks = append(checks, "vulncheck")
	require.ElementsMatch(t, dependencies["check-sandbox"], checks)
}

// lockedPlaywright is the version hack/playwright-version.sh reads, which the image's build installs the Chromium of
// and ui-e2e holds the image to; the package @playwright/test of ui/package.json has to be the same one.
func lockedPlaywright(t *testing.T) string {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "../../hack/playwright-version.sh", "../../ui/bun.lock").Output()
	require.NoError(t, err)
	version := strings.TrimSpace(string(output))
	manifest, err := os.ReadFile("../../ui/package.json")
	require.NoError(t, err)
	var declared struct {
		DevDependencies map[string]string `json:"devDependencies"`
	}
	require.NoError(t, json.Unmarshal(manifest, &declared))
	require.Equal(t, declared.DevDependencies["@playwright/test"], version)
	return version
}
