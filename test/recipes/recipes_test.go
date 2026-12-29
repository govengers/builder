// Package recipes_test holds the division of the project's own check into parts (hack/recipes.json)
// to what `just check-sandbox` runs, so no check gets lost or runs twice.
package recipes_test

import (
	"encoding/json"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/pkg/api"
)

// header is a recipe's first line in the justfile: its name, its parameters, its dependencies.
var header = regexp.MustCompile(`(?m)^(_?[a-z][a-z0-9-]*)( (?:[^:="\n]|="[^"\n]*")*)?:([^=\n]*)$`)

// generatedPackages is the justfile's list of the packages that hold generated Go files, generatedFile the line
// that makes a file one.
var (
	generatedPackages = regexp.MustCompile(`(?m)^generated_packages := "([^"]*)"$`)
	generatedFile     = regexp.MustCompile(`(?m)^// Code generated .* DO NOT EDIT\.$`)
)

// sideBySide is the list of the recipes part-rest-beside runs side by side.
var sideBySide = regexp.MustCompile(`(?m)^side_by_side := "([^"]*)"$`)

var embedDirective = regexp.MustCompile(`(?m)^//go:embed[ \t]+(.+)$`)

// declaredRecipes are the recipes of hack/recipes.json by name.
func declaredRecipes(t *testing.T) map[string]api.Recipe {
	t.Helper()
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
	return recipes
}

func TestThePartsOfCheckRunWhatCheckSandboxRuns(t *testing.T) {
	justfile, err := os.ReadFile("../../justfile")
	require.NoError(t, err)
	dependencies := map[string][]string{}
	for _, match := range header.FindAllStringSubmatch(string(justfile), -1) {
		dependencies[match[1]] = strings.Fields(match[3])
	}
	recipes := declaredRecipes(t)

	var parts, checks []string
	for _, part := range recipes["check"].Parts {
		require.Len(t, part.Command, 2, part.Name)
		require.Equal(t, "just", part.Command[0], part.Name)
		name := part.Command[1]
		require.Contains(t, dependencies, name, "part %s runs no recipe of the justfile", part.Name)
		parts = append(parts, name)
		switch name {
		case "part-build": // the program part-service-built runs, no check of its own
		case "part-service-built", "part-unit": // together the recipe `test`
		case "part-lint": // with lint-vet beside the suite, the recipe `lint`
			require.Equal(t, []string{"lint-golangci"}, dependencies[name])
		case "part-generated":
			checks = append(checks, dependencies[name]...)
		case "part-rest-beside":
			beside := sideBySide.FindSubmatch(justfile)
			require.NotNil(t, beside, "part-rest-beside's recipes side by side")
			require.Contains(t, body(t, string(justfile), name), "hack/side-by-side.sh {{side_by_side}}")
			run := strings.Fields(string(beside[1]))
			require.Subset(t, slices.Concat(run, dependencies["part-lint"]), dependencies["lint"], "the halves of lint")
			require.NotContains(t, run, "lint-golangci", "it has a part of its own")
			require.Equal(t, "\n", body(t, string(justfile), "lint"), "a command of lint itself runs in no part")
			checks = append(checks, "lint")
			checks = append(checks, slices.DeleteFunc(run, func(recipe string) bool { return slices.Contains(dependencies["lint"], recipe) })...)
		case "part-takeover": // test-takeover, its server built without the count of what it covers
			require.Contains(t, body(t, string(justfile), name), `E2E_COVER= "{{just_executable()}}" test-takeover`+"\n")
			checks = append(checks, "test-takeover")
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
	require.Subset(t, parts, []string{"part-build", "part-service-built", "part-unit", "part-takeover", "part-ui", "part-lint"})
	require.ElementsMatch(t, slices.Compact(slices.Sorted(slices.Values(parts))), parts, "a part runs twice")
	checks = append(checks, "test")
	require.Equal(t, []string{"just", "vulncheck"}, recipes["vulncheck"].Command)
	checks = append(checks, "vulncheck")
	require.ElementsMatch(t, dependencies["check-sandbox"], checks)
	// a live recipe without the part `generated` still runs all of it in one part
	require.Equal(t, []string{"generate-check", "db-check", "part-lint", "part-rest-beside"}, dependencies["part-rest"])
}

// part-service-built runs the program part-build left (B168).
func TestPartBuildBuildsWhatPartServiceBuiltRuns(t *testing.T) {
	read, err := os.ReadFile("../../justfile")
	require.NoError(t, err)
	justfile := string(read)
	require.Contains(t, body(t, justfile, "part-build"), `go test -c -race -ldflags="-s -w" -o sandbox/service.test ./internal/service`+"\n")
	require.Contains(t, justfile, `part-service-built binary="/opt/builder/inputs/build/sandbox/service.test":`)
	require.Contains(t, body(t, justfile, "part-service-built"), `hack/shard-tests.sh -binary "{{binary}}" -inputs hack/service-inputs ./internal/service -json`)
	require.NotContains(t, body(t, justfile, "part-service-built"), "go test")

	parts := map[string]api.RecipePart{}
	for _, part := range declaredRecipes(t)["check"].Parts {
		parts[part.Name] = part
	}
	require.Equal(t, []string{"sandbox/service.test"}, parts["build"].Outputs, "what part-service-built finds below inputs/build")
	require.Equal(t, []string{"just", "part-service-built"}, parts["service"].Command)
	require.Equal(t, []string{"build"}, parts["service"].Needs)
}

// go test -c runs no vet: the lint beside the build does, on the test files too. The linter is run as the
// recipe `lint` does, on a module whose one fault for vet is in a test file, or in one of the tag e2e.
func TestLintFailsOnAFaultInATestFile(t *testing.T) {
	read, err := os.ReadFile("../../justfile")
	require.NoError(t, err)
	justfile := string(read)
	beside := sideBySide.FindStringSubmatch(justfile)
	require.NotNil(t, beside)
	require.Contains(t, strings.Fields(beside[1]), "lint-vet")
	require.Contains(t, justfile, "\npart-lint: lint-golangci\n")
	require.Contains(t, justfile, "\nlint: lint-vet lint-golangci\n")
	require.Contains(t, body(t, justfile, "lint-golangci"), "golangci-lint run --allow-serial-runners ./...\n")
	if _, err := exec.LookPath("golangci-lint"); err != nil {
		t.Skip("golangci-lint is not installed, and so lint fails here")
	}
	settings, err := os.ReadFile("../../.golangci.yml") // read here, so that a change of it is a new test for go's cache
	require.NoError(t, err)

	lint := func(test, endToEnd string) (string, error) {
		module := t.TempDir()
		for name, content := range map[string]string{
			".golangci.yml": string(settings),
			"go.mod":        "module example.com/vetted\n\ngo 1.24\n", "a.go": "// Package vetted is linted.\npackage vetted\n",
			"a_test.go":   "package vetted\n\nimport \"testing\"\n\nfunc TestA(t *testing.T) { " + test + " }\n",
			"e2e_test.go": "//go:build e2e\n\npackage vetted\n\nimport \"testing\"\n\nfunc TestB(t *testing.T) { " + endToEnd + " }\n",
		} {
			require.NoError(t, os.WriteFile(filepath.Join(module, name), []byte(content), 0o600))
		}
		// parallel: the lock of the recipe's flag is the user's, and another checkout may hold it
		command := exec.CommandContext(t.Context(), "golangci-lint", "run", "--allow-parallel-runners", "./...")
		command.Dir, command.Env = module, append(os.Environ(), "GOWORK=off", "GOFLAGS=")
		output, err := command.CombinedOutput()
		return string(output), err
	}
	const sound, fault = `t.Logf("%s", "")`, `t.Logf("%d", "")`
	output, err := lint(sound, sound)
	require.NoError(t, err, output)
	for name, tests := range map[string][2]string{"a test file": {fault, sound}, "a file of the tag e2e": {sound, fault}} {
		output, err := lint(tests[0], tests[1])
		require.Error(t, err, "lint does not vet %s", name)
		require.Contains(t, output, "(govet)", name)
	}
}

// The linter reports nothing in generated files, so the recipe `lint` vets each package that holds one.
func TestLintVetsEveryPackageWithGeneratedCode(t *testing.T) {
	read, err := os.ReadFile("../../justfile")
	require.NoError(t, err)
	justfile := string(read)
	require.Contains(t, body(t, justfile, "lint-vet"), "go vet {{generated_packages}}\n")
	declared := generatedPackages.FindStringSubmatch(justfile)
	require.NotNil(t, declared, "generated_packages")
	holding := map[string]bool{}
	require.NoError(t, filepath.WalkDir("../..", func(path string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case entry.IsDir() && slices.Contains([]string{".git", "node_modules", "sandbox", "testdata"}, entry.Name()):
			return filepath.SkipDir
		case entry.IsDir() || filepath.Ext(path) != ".go":
			return nil
		}
		source, err := os.ReadFile(path) //nolint:gosec // G304: a source file of this repository
		if generatedFile.Match(source) {
			holding["./"+filepath.ToSlash(filepath.Dir(strings.TrimPrefix(path, "../../")))] = true
		}
		return err
	}))
	require.ElementsMatch(t, slices.Collect(maps.Keys(holding)), strings.Fields(declared[1]))
}

// What the shards of part-service-built may read is one list: the tree they will see, which holds
// what they run beside the tests' own files. Every line names something that is there.
func TestTheServiceShardsInputsNameWhatIsThere(t *testing.T) {
	read, err := os.ReadFile("../../hack/service-inputs")
	require.NoError(t, err)
	var patterns []string
	for line := range strings.Lines(string(read)) {
		if line = strings.TrimSuffix(line, "\n"); line != "" && !strings.HasPrefix(line, "#") { // as the script reads it
			patterns = append(patterns, line)
		}
	}
	for _, needed := range []string{"go.mod", "justfile", "hack/postgrestest.sh", "hack/shard-tests.sh", "hack/service-inputs", "internal/service/parts.go"} {
		require.True(t, model.ReadsInput(patterns, needed), "%s is not among the inputs of the service shards", needed)
	}
	for _, pattern := range patterns {
		found, err := filepath.Glob("../../" + strings.TrimSuffix(pattern, "/..."))
		require.NoError(t, err)
		require.NotEmpty(t, found, "%s names nothing", pattern)
	}
	// the list is the only one: a part that runs the built program declares it and nothing else
	for name, recipe := range declaredRecipes(t) {
		for _, part := range recipe.Parts {
			if slices.Contains(part.Command, "part-service-built") {
				require.ElementsMatch(t, patterns, part.Inputs, "the inputs of %s of %s differ from hack/service-inputs", part.Name, name)
			}
		}
	}
}

// The part `lint` sees only its inputs, and golangci-lint does not miss what it does not see: a package
// left out is not linted and a missing .golangci.yml leaves the linter's defaults, both green. So
// every file the linter reads is held to the list here, where the whole tree is. The linter itself is
// in the sandbox image, whose digest is part of every run's key in the record.
func TestTheLintPartSeesEverythingTheLinterReads(t *testing.T) {
	var inputs []string
	for name, recipe := range declaredRecipes(t) {
		for _, part := range recipe.Parts {
			if !slices.Contains(part.Command, "part-lint") {
				continue
			}
			require.NotEmpty(t, part.Inputs, "the inputs of %s of %s", part.Name, name)
			inputs = part.Inputs
		}
	}
	require.NotEmpty(t, inputs, "no recipe has the part lint")
	read := []string{"go.mod", "go.sum", "justfile", ".golangci.yml"}
	read = append(read, goSources(t, "../..")...)
	for _, name := range read {
		require.True(t, model.ReadsInput(inputs, name), "%s is read by the linter and is not among its inputs", name)
	}
}

// goSources are the files of the module's packages, as ./... takes them, and the files they embed,
// relative to root.
func goSources(t *testing.T, root string) []string {
	t.Helper()
	var sources []string
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == root {
			return err
		}
		if entry.IsDir() {
			_, nested := os.Stat(filepath.Join(path, "go.mod"))
			if nested == nil || entry.Name() == "testdata" || entry.Name() == "node_modules" || strings.ContainsAny(entry.Name()[:1], "._") {
				return filepath.SkipDir
			}
			return nil
		}
		if filepath.Ext(path) != ".go" {
			return nil
		}
		sources = append(sources, path)
		content, err := os.ReadFile(path) //nolint:gosec // a file of the repository
		if err != nil {
			return err
		}
		for _, directive := range embedDirective.FindAllSubmatch(content, -1) {
			for _, pattern := range strings.Fields(string(directive[1])) {
				sources = append(sources, embedded(t, filepath.Join(filepath.Dir(path), strings.TrimPrefix(pattern, "all:")))...)
			}
		}
		return nil
	}))
	for index, path := range sources {
		relative, err := filepath.Rel(root, path)
		require.NoError(t, err)
		sources[index] = filepath.ToSlash(relative)
	}
	return sources
}

// embedded are the files a pattern of go:embed names.
func embedded(t *testing.T, pattern string) []string {
	t.Helper()
	matches, err := filepath.Glob(pattern)
	require.NoError(t, err)
	require.NotEmpty(t, matches, "go:embed %s names nothing", pattern)
	var files []string
	for _, match := range matches {
		require.NoError(t, filepath.WalkDir(match, func(path string, entry fs.DirEntry, err error) error { //nolint:gosec // what a directive of the repository names
			if err == nil && !entry.IsDir() {
				files = append(files, path)
			}
			return err
		}))
	}
	return files
}

// The script holds the reads of part-service-built to hack/service-inputs by a matcher of its own: on both
// shapes it takes it accepts what a tree cut by model.ReadsInput holds and nothing else, and the shapes it
// does not take it refuses.
func TestShardTestsMatchesInputsAsTheCutTreeDoes(t *testing.T) {
	script, err := filepath.Abs("../../hack/shard-tests.sh")
	require.NoError(t, err)
	root := t.TempDir()
	paths := []string{
		"go.mod", "a.go", "é.dat", "fixtures/é.dat", "fixtures/ab.dat", "fixtures/.hidden", "fixtures/a^b.dat", "fixtures/a+b.dat",
		"fixtures/a{1}.dat", "fixtures/deep/é.dat", "fixtures/ab.dat ", "internal/service/parts.go", "internal/service/testdata/nested/one", "internal/services.go",
	}
	log := "# test log\n"
	for _, path := range paths {
		require.NoError(t, os.MkdirAll(filepath.Join(root, filepath.Dir(path)), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, path), nil, 0o600))
		log += "open " + path + "\n"
	}
	require.NoError(t, os.WriteFile(filepath.Join(root, "testlog"), []byte(log), 0o600))
	unlisted := func(pattern string) (string, error) {
		require.NoError(t, os.WriteFile(filepath.Join(root, "inputs"), []byte(pattern+"\n"), 0o600))
		command := exec.CommandContext(t.Context(), script, "-unlisted", "inputs", "testlog", ".")
		command.Dir = root
		output, err := command.Output()
		return string(output), err
	}

	for _, pattern := range []string{
		"go.mod", "é.dat", "fixtures/é.dat", "fixtures/ab.dat", "fixtures/a^b.dat", "fixtures/a+b.dat", "fixtures/a{1}.dat",
		"fixtures/...", "fixtures/deep/...", "internal/service/parts.go", "internal/service/...", "internal/...",
	} {
		output, err := unlisted(pattern)
		require.NoError(t, err, pattern)
		outside := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
		for _, path := range paths {
			require.Equal(t, model.ReadsInput([]string{pattern}, path), !slices.Contains(outside, path), "pattern %s, path %q", pattern, path)
		}
	}
	for _, pattern := range []string{
		"*", "*.go", "fixtures/*", "fixtures/*.dat", "fixtures/??.dat", "fixtures/[ab].dat", `fixtures/a\*`, "internal/*/testdata", "inter*/...",
		"/go.mod", "fixtures//a", "./go.mod", "fixtures/..", "internal/service", "gone.dat", "gone/...", "go.mod/...", "go.mod ", "",
	} {
		_, err := unlisted(pattern)
		require.Error(t, err, "the shape %q is taken", pattern)
	}
}

// takeoverCases is the justfile's pattern of the end-to-end tests that part-takeover runs and part-rest leaves out.
var takeoverCases = regexp.MustCompile(`(?m)^takeover_cases := "([^"]*)"$`)

var testFunction = regexp.MustCompile(`(?m)^func (Test[A-Za-z0-9_]*)\(t \*testing\.T\)`)

// One part runs what the pattern matches and the other one skips it, so each test runs in exactly one; the files of
// the takeover cases hold nothing the pattern misses, and no other file a test it takes.
func TestEveryEndToEndTestRunsInExactlyOnePart(t *testing.T) {
	read, err := os.ReadFile("../../justfile")
	require.NoError(t, err)
	justfile := string(read)
	declared := takeoverCases.FindStringSubmatch(justfile)
	require.NotNil(t, declared, "takeover_cases")
	require.Contains(t, justfile, "\n"+`test-takeover: e2e-build (_e2e-suite ("-run " + takeover_cases + " -parallel " + takeover_parallel) "takeover")`+"\n")
	require.Contains(t, body(t, justfile, "test-e2e"), `_e2e-suite "-skip {{takeover_cases}}"`)
	pattern := regexp.MustCompile(declared[1])
	apart := []string{"takeover_test.go", "faults_test.go", "standbyfaults_test.go", "output_test.go", "quiet_test.go", "gone_test.go"}
	files, err := filepath.Glob("../e2e/*_test.go")
	require.NoError(t, err)
	taken := 0
	for _, file := range files {
		source, err := os.ReadFile(file) //nolint:gosec // G304: a source file of this repository
		require.NoError(t, err)
		for _, match := range testFunction.FindAllStringSubmatch(string(source), -1) {
			require.Equal(t, slices.Contains(apart, filepath.Base(file)), pattern.MatchString(match[1]), "%s in %s", match[1], file)
			if pattern.MatchString(match[1]) {
				taken++
			}
		}
	}
	require.Positive(t, taken, "part-takeover runs no test")
}

// The programs of the end-to-end suite are built side by side, each by a recipe that hack/side-by-side.sh waits
// for on its own, into a directory that holds nothing of an earlier run.
func TestEveryProgramOfTheSuiteIsBuiltAnewByARecipeOfItsOwn(t *testing.T) {
	t.Parallel()
	source, err := os.ReadFile(filepath.Join("..", "..", "justfile"))
	require.NoError(t, err)
	justfile := string(source)

	require.Contains(t, justfile, "\ne2e-build:\n    rm -rf sandbox/e2e-build\n    mkdir -p sandbox/e2e-build\n    JUST=\"{{just_executable()}}\" hack/side-by-side.sh {{e2e_programs}}\n\n")
	require.Contains(t, justfile, "\ne2e_programs := \"_e2e-fakedocker _e2e-fakeengine _e2e-cli _e2e-suite-binary _e2e-server\"\n")
	built := regexp.MustCompile(`(?m)^_e2e-(?:server|suite-binary|fakedocker|fakeengine|cli):\n    go (?:build|test -c) .*-o sandbox/e2e-build/.*\n\n`)
	require.Len(t, built.FindAllString(justfile, -1), 5, "one command each: its exit status is the recipe's")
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
