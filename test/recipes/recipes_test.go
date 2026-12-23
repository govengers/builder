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
var header = regexp.MustCompile(`(?m)^(_?[a-z][a-z0-9-]*)( [^:=\n]*)?:([^=\n]*)$`)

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
		case "part-ui": // on the browser image: test-typescript, and the journeys, which check-sandbox cannot run
			requireUIPartRunsTestTypescriptAndTheJourneys(t, string(justfile), dependencies)
			checks = append(checks, "test-typescript")
			require.Equal(t, "builder-browser:playwright-"+lockedPlaywright(t), part.Image,
				"the browser image's tag names the Chromium of ui/bun.lock: change it with the lock file")
			require.Zero(t, part.Shards, "every shard would run all journeys")
		default:
			checks = append(checks, name)
		}
	}
	require.Subset(t, parts, []string{"part-service", "part-unit", "part-ui"})
	require.ElementsMatch(t, slices.Compact(slices.Sorted(slices.Values(parts))), parts, "a part runs twice")
	checks = append(checks, "test")
	require.Equal(t, []string{"just", "vulncheck"}, recipes["vulncheck"].Command)
	checks = append(checks, "vulncheck")
	require.ElementsMatch(t, dependencies["check-sandbox"], checks)
}

// requireUIPartRunsTestTypescriptAndTheJourneys holds part-ui, which runs neither recipe by its name: it takes them apart
// so that dependencies are installed once and the frontend is type-checked and built once.
func requireUIPartRunsTestTypescriptAndTheJourneys(t *testing.T, justfile string, dependencies map[string][]string) {
	t.Helper()
	require.Equal(t, []string{"ui-check", "_ui-bundle"}, dependencies["test-typescript"])
	require.Equal(t, []string{"ui-install", "_ui-checks"}, dependencies["ui-check"])
	require.Equal(t, []string{"ui-install"}, dependencies["part-ui"])
	require.Contains(t, body(t, justfile, "part-ui"), "hack/side-by-side.sh _ui-checks _ui-journeys\n")
	require.Equal(t, `FULL=true "{{just_executable()}}" --no-deps ui-e2e`+"\n", body(t, justfile, "_ui-journeys"))
	// --no-deps: ui-install is all ui-e2e may depend on, and part-ui has run it
	require.Equal(t, []string{"ui-install"}, dependencies["ui-e2e"])
	// the journeys' bundle is the build of _ui-bundle without its type check, which _ui-checks makes
	require.Contains(t, body(t, justfile, "ui-e2e"), "hack/side-by-side.sh _ui-e2e-bundle ")
	require.Equal(t, "cd ui && bunx vite build\n", body(t, justfile, "_ui-e2e-bundle"))
	require.Equal(t, "cd ui && bun run build\n", body(t, justfile, "_ui-bundle"))
	require.Contains(t, body(t, justfile, "_ui-checks"), "vue-tsc --noEmit -p tsconfig.json\n")
	require.Contains(t, body(t, justfile, "_ui-checks"), "bun test src\n")
	require.Equal(t, "vue-tsc --noEmit -p tsconfig.json && vite build", manifest(t).Scripts["build"])
}

// body is the lines of a recipe without their indent.
func body(t *testing.T, justfile, recipe string) string {
	t.Helper()
	found := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(recipe) + `[ :][^\n]*\n((?:(?:    [^\n]*)?\n)*)`).FindStringSubmatch(justfile)
	require.NotNil(t, found, "the recipe %s", recipe)
	lines := strings.TrimRight(strings.ReplaceAll("\n"+found[1], "\n    ", "\n"), "\n")
	return strings.TrimLeft(lines, "\n") + "\n"
}

// packageJSON is what of ui/package.json the tests hold.
type packageJSON struct {
	Scripts         map[string]string `json:"scripts"`
	DevDependencies map[string]string `json:"devDependencies"`
}

func manifest(t *testing.T) packageJSON {
	t.Helper()
	read, err := os.ReadFile("../../ui/package.json")
	require.NoError(t, err)
	var declared packageJSON
	require.NoError(t, json.Unmarshal(read, &declared))
	return declared
}

// lockedPlaywright is the version hack/playwright-version.sh reads, which the image's build installs the Chromium of
// and ui-e2e holds the image to; the package @playwright/test of ui/package.json has to be the same one.
func lockedPlaywright(t *testing.T) string {
	t.Helper()
	output, err := exec.CommandContext(t.Context(), "../../hack/playwright-version.sh", "../../ui/bun.lock").Output()
	require.NoError(t, err)
	version := strings.TrimSpace(string(output))
	require.Equal(t, manifest(t).DevDependencies["@playwright/test"], version)
	return version
}
