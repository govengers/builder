package main

import (
	"bufio"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"go.yaml.in/yaml/v3"

	"github.com/govengers/builder/internal/model"
)

// The files a deployment reads the server's settings from, relative to this package.
const (
	deploymentDocument = "../../docs/deployment.md"
	composeFile        = "../../deploy/compose/compose.yaml"
	environmentExample = "../../deploy/compose/.env.example"
	// an agent on another host than the server's (B134)
	agentComposeFile        = "../../deploy/compose/compose.agent.yaml"
	agentEnvironmentExample = "../../deploy/compose/.env.agent.example"
)

// runtimeVariables are read by the Go runtime, not by the server's configuration.
var runtimeVariables = []string{"GOMEMLIMIT"}

// setting is one declaration of the server's configuration: required, or with its default as an
// operator writes it in an environment file ("" for an empty default).
type setting struct {
	required     bool
	defaultValue string
}

// declaredSettings reads every config.<Type>("NAME") of this package's source with the literal of
// its .Default(...), whatever the line breaks: the declarations are the source of truth.
func declaredSettings(t *testing.T) map[string]setting {
	t.Helper()
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	return declaredIn(t, files)
}

// declaredIn is declaredSettings of the source files named.
func declaredIn(t *testing.T, files []string) map[string]setting {
	t.Helper()
	declared := map[string]setting{}
	fileSet := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fileSet, name, nil, 0)
		require.NoError(t, err)
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			if key, ok := declaration(call); ok {
				if _, seen := declared[key]; !seen {
					declared[key] = setting{required: true}
				}
				return true
			}
			if method, ok := call.Fun.(*ast.SelectorExpr); ok && method.Sel.Name == "Default" {
				key, found := declarationBelow(method.X)
				require.True(t, found, "a .Default(...) at %s without a config declaration below it", fileSet.Position(call.Pos()))
				require.Len(t, call.Args, 1)
				declared[key] = setting{defaultValue: literal(t, fileSet, call.Args[0])}
			}
			return true
		})
	}
	require.NotEmpty(t, declared, "no config declarations found in cmd/server")
	return declared
}

// declaration answers the key of a call config.String("KEY") (or Int, Bool, StringArray).
func declaration(call *ast.CallExpr) (string, bool) {
	function, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || len(call.Args) != 1 {
		return "", false
	}
	pkg, ok := function.X.(*ast.Ident)
	if !ok || pkg.Name != "config" || !slices.Contains([]string{"String", "Int", "Bool", "StringArray"}, function.Sel.Name) {
		return "", false
	}
	argument, ok := call.Args[0].(*ast.BasicLit)
	if !ok || argument.Kind != token.STRING {
		return "", false
	}
	key, err := strconv.Unquote(argument.Value)
	return key, err == nil
}

// declarationBelow follows a method chain (config.Int("X").NotEmpty()...) down to its declaration.
func declarationBelow(expression ast.Expr) (string, bool) {
	for {
		call, ok := expression.(*ast.CallExpr)
		if !ok {
			return "", false
		}
		if key, ok := declaration(call); ok {
			return key, true
		}
		method, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return "", false
		}
		expression = method.X
	}
}

// literal renders a default as an environment file holds it; a default that is not a literal
// fails, because this check could not compare it.
func literal(t *testing.T, fileSet *token.FileSet, expression ast.Expr) string {
	t.Helper()
	switch value := expression.(type) {
	case *ast.BasicLit:
		if value.Kind == token.STRING {
			unquoted, err := strconv.Unquote(value.Value)
			require.NoError(t, err)
			return unquoted
		}
		return value.Value
	case *ast.Ident:
		switch value.Name {
		case "nil":
			return ""
		case "true", "false":
			return value.Name
		}
	}
	require.Failf(t, "default is not a literal", "at %s: write the default as a literal so the deployment check can compare it", fileSet.Position(expression.Pos()))
	return ""
}

// documentedSettings reads the table of docs/deployment.md: a default cell in backticks is the
// value, "required" marks a required setting, any other text an empty default.
func documentedSettings(t *testing.T) map[string]setting {
	t.Helper()
	row := regexp.MustCompile("^\\| `([A-Z][A-Z0-9_]*)` \\| ([^|]*) \\|")
	documented := map[string]setting{}
	for _, line := range lines(t, deploymentDocument) {
		match := row.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		cell := strings.TrimSpace(match[2])
		switch {
		case strings.HasPrefix(cell, "`"):
			documented[match[1]] = setting{defaultValue: strings.Trim(strings.Fields(cell)[0], "`")}
		case strings.HasPrefix(cell, "required"):
			documented[match[1]] = setting{required: true}
		default:
			documented[match[1]] = setting{}
		}
	}
	return documented
}

// composeService is what the checks read of a service in compose.yaml.
type composeService struct {
	Environment map[string]string `yaml:"environment"`
	Volumes     []yaml.Node       `yaml:"volumes"` // short (a string) or long (a mapping) syntax
}

type composeVolume struct {
	Type   string `yaml:"type"`
	Source string `yaml:"source"`
	Target string `yaml:"target"`
}

// readCompose parses compose.yaml: its services, and the document's tree for the interpolations.
func readCompose(t *testing.T) (map[string]composeService, *yaml.Node) {
	t.Helper()
	return readComposeFile(t, composeFile)
}

// readComposeFile is readCompose of another compose file.
func readComposeFile(t *testing.T, path string) (map[string]composeService, *yaml.Node) {
	t.Helper()
	content, err := os.ReadFile(path) //nolint:gosec // G304: one of the deployment files this file's constants name
	require.NoError(t, err)
	var document struct {
		Services map[string]composeService `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal(content, &document))
	var tree yaml.Node
	require.NoError(t, yaml.Unmarshal(content, &tree))
	return document.Services, &tree
}

// composeEnvironment is services.server.environment of compose.yaml: each name with its value.
func composeEnvironment(t *testing.T) map[string]string {
	t.Helper()
	services, _ := readCompose(t)
	server, ok := services["server"]
	require.True(t, ok, "no service server in %s", composeFile)
	require.NotEmpty(t, server.Environment, "no environment of the service server in %s", composeFile)
	return server.Environment
}

// interpolation is a variable compose reads, with its default if written ${NAME:-default}.
var interpolation = regexp.MustCompile(`\$\{([A-Z][A-Z0-9_]*)(:-([^}]*))?`)

// composeVariables reads every ${NAME...} in the values of compose.yaml (comments are not read)
// with the defaults written for it.
func composeVariables(t *testing.T, path string) map[string][]string {
	t.Helper()
	_, tree := readComposeFile(t, path)
	variables := map[string][]string{}
	var walk func(node *yaml.Node)
	walk = func(node *yaml.Node) {
		if node.Kind == yaml.ScalarNode {
			for _, match := range interpolation.FindAllStringSubmatch(node.Value, -1) {
				if match[2] != "" {
					variables[match[1]] = append(variables[match[1]], match[3])
				} else if _, seen := variables[match[1]]; !seen {
					variables[match[1]] = nil
				}
			}
		}
		for _, child := range node.Content {
			walk(child)
		}
	}
	walk(tree)
	require.NotEmpty(t, variables, "no variables read by %s", path)
	return variables
}

// exampleValues reads NAME=value lines of .env.example.
func exampleValues(t *testing.T, path string) map[string]string {
	t.Helper()
	values := map[string]string{}
	for _, line := range lines(t, path) {
		if name, value, ok := strings.Cut(line, "="); ok && !strings.HasPrefix(line, "#") {
			values[name] = value
		}
	}
	return values
}

func lines(t *testing.T, path string) []string {
	t.Helper()
	file, err := os.Open(path) //nolint:gosec // G304: path is one of the deployment files named by this file's constants
	require.NoError(t, err)
	defer file.Close()
	var read []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		read = append(read, scanner.Text())
	}
	require.NoError(t, scanner.Err())
	return read
}

func TestTheDeploymentTableDocumentsEverySettingWithItsDefault(t *testing.T) {
	t.Parallel()
	declared := declaredSettings(t)
	require.Equal(t, declared, documentedSettings(t), "docs/deployment.md, Configuration: names and defaults as declared in cmd/server")
}

func TestComposePassesEverySettingWithItsDefault(t *testing.T) {
	t.Parallel()
	declared := declaredSettings(t)
	environment := composeEnvironment(t)
	forwarded := slices.DeleteFunc(slices.Sorted(maps.Keys(environment)), func(name string) bool {
		return slices.Contains(runtimeVariables, name)
	})
	require.Equal(t, slices.Sorted(maps.Keys(declared)), forwarded, "the server's environment in compose.yaml: every setting, nothing else")
	for name, value := range environment {
		if slices.Contains(runtimeVariables, name) {
			continue
		}
		match := interpolation.FindStringSubmatch(value)
		if match == nil || match[1] != name || match[2] == "" || match[0]+"}" != value {
			continue // a value compose fixes or composes; only ${NAME:-default} promises the server's default
		}
		require.Equal(t, declared[name].defaultValue, match[3], "compose.yaml's default of %s", name)
	}
}

// The CLI ends its listing of a tree at the server's default bound of files (B71).
func TestTheWorkspaceFilesDefaultIsTheModels(t *testing.T) {
	t.Parallel()
	require.Equal(t, strconv.Itoa(model.DefaultWorkspaceMaximumFiles), declaredSettings(t)["WORKSPACE_MAXIMUM_FILES"].defaultValue)
	require.Equal(t, strconv.FormatInt(model.BlobDiskFloor>>30, 10), declaredSettings(t)["BLOB_DISK_FLOOR_GIBIBYTES"].defaultValue)
}

// compose.yaml chooses no EXECUTION: an .env without it (one from before the agents) fails every
// command, so an upgrade never switches a host by accident (W8g-1).
func TestComposeRequiresExecution(t *testing.T) {
	t.Parallel()
	require.Regexp(t, `^\$\{EXECUTION:\?set EXECUTION in \.env`, composeEnvironment(t)["EXECUTION"], "required, no default")
}

// agentSource is the agent's settings' source (cmd/builder, loadAgentSettings).
const agentSource = "../builder/agent.go"

// The agent's service of both files passes every setting of the agent and nothing else, each
// ${NAME:-default} with the agent's own default: a value in .env reaches the agent (W8g, B134).
func TestComposePassesEveryAgentSettingWithItsDefault(t *testing.T) {
	t.Parallel()
	declared := declaredIn(t, []string{agentSource})
	for _, path := range []string{composeFile, agentComposeFile} {
		services, _ := readComposeFile(t, path)
		environment := services["agent"].Environment
		forwarded := slices.DeleteFunc(slices.Sorted(maps.Keys(environment)), func(name string) bool {
			return slices.Contains(runtimeVariables, name)
		})
		require.Equal(t, slices.Sorted(maps.Keys(declared)), forwarded, "the agent's environment in %s: every setting, nothing else", path)
		for name, value := range environment {
			match := interpolation.FindStringSubmatch(value)
			if match == nil || match[1] != name || match[2] == "" || match[0]+"}" != value {
				continue // a value compose fixes or composes
			}
			require.Equal(t, declared[name].defaultValue, match[3], "%s's default of the agent's %s", path, name)
		}
	}
}

// compose.agent.yaml is compose.yaml's agent for another host (B134): it fetches from the server,
// mounts nothing of the server's data, and requires the server's URL and its own key.
func TestTheAgentOfAnotherHostReachesTheServerAlone(t *testing.T) {
	t.Parallel()
	local, _ := readCompose(t)
	services, _ := readComposeFile(t, agentComposeFile)
	require.Len(t, services, 1, "the agent only")
	agent := services["agent"]
	require.Equal(t, "directory", local["agent"].Environment["OBJECTS_FROM"])
	require.Equal(t, "server", agent.Environment["OBJECTS_FROM"])
	require.Regexp(t, `^\$\{BUILDER_URL:\?`, agent.Environment["BUILDER_URL"])
	require.Regexp(t, `^\$\{BUILDER_AGENT_KEY:\?`, agent.Environment["BUILDER_AGENT_KEY"])
	for _, node := range agent.Volumes {
		var volume composeVolume
		require.NoError(t, node.Decode(&volume))
		require.NotContains(t, volume.Source, "/git", "no mount of the server's repositories")
	}
	require.Len(t, agent.Volumes, len(local["agent"].Volumes)-1, "compose.yaml's mounts but the repositories'")
}

func TestTheEnvironmentExampleHoldsWhatComposeReadsWithItsDefaults(t *testing.T) {
	t.Parallel()
	for path, examplePath := range map[string]string{composeFile: environmentExample, agentComposeFile: agentEnvironmentExample} {
		variables := composeVariables(t, path)
		example := exampleValues(t, examplePath)
		require.Equal(t, slices.Sorted(maps.Keys(variables)), slices.Sorted(maps.Keys(example)), "%s: a line for every variable %s reads, nothing else", examplePath, path)
		for name, defaults := range variables {
			for _, defaultValue := range defaults {
				require.Equal(t, defaultValue, example[name], "%s's %s against ${%s:-...} of %s", examplePath, name, name, path)
			}
		}
	}
}

func TestTheDataDirectoryIsMountedAtTheSamePath(t *testing.T) {
	t.Parallel()
	services, _ := readCompose(t)
	dataDirectory := composeEnvironment(t)["DATA_DIRECTORY"]
	for _, node := range services["server"].Volumes {
		var volume composeVolume
		if node.Kind != yaml.MappingNode {
			continue // the short syntax: no data directory, whose path may hold a colon
		}
		require.NoError(t, node.Decode(&volume))
		if volume.Target == dataDirectory {
			require.Equal(t, "bind", volume.Type)
			require.Equal(t, dataDirectory, volume.Source, "the server hands host paths to the Docker daemon (B70)")
			return
		}
	}
	require.Fail(t, "the server does not mount DATA_DIRECTORY", "target %s", dataDirectory)
}

// SANDBOX_TMPFS_MEBIBYTES' default is the one the agent reads too (B70, B90): the server writes it as
// a literal for the checks above, and this ties it to model.DefaultSandboxTmpfsMebibytes.
func TestTheServersTmpfsDefaultIsTheAgents(t *testing.T) {
	t.Parallel()
	require.Equal(t, strconv.Itoa(model.DefaultSandboxTmpfsMebibytes), declaredSettings(t)["SANDBOX_TMPFS_MEBIBYTES"].defaultValue)
	require.Equal(t, strconv.Itoa(model.DefaultSandboxTmpfsMebibytes), declaredIn(t, []string{agentSource})["SANDBOX_TMPFS_MEBIBYTES"].defaultValue)
}

// serverExecutionFile is the override a host that still runs M1's executor adds (W8g-1).
const serverExecutionFile = "../../deploy/compose/compose.server-execution.yaml"

// compose.server-execution.yaml alone makes the merged server M1's (W8g-1): EXECUTION=server, the
// Docker socket and its group, which compose.yaml's server no longer has, and M1's executor's
// settings with compose.yaml's defaults, so the merge of both files is an unswitched host's server.
func TestTheServerExecutionOverrideGivesTheServerBackWhatM1Needs(t *testing.T) {
	t.Parallel()
	content, err := os.ReadFile(serverExecutionFile)
	require.NoError(t, err)
	var override struct {
		Services map[string]struct {
			GroupAdd    []string          `yaml:"group_add"`
			Environment map[string]string `yaml:"environment"`
			Volumes     []composeVolume   `yaml:"volumes"`
		} `yaml:"services"`
	}
	require.NoError(t, yaml.Unmarshal(content, &override))
	require.Len(t, override.Services, 1, "the server only: the agent's profile stays off")
	server := override.Services["server"]
	require.Equal(t, "server", server.Environment["EXECUTION"])
	require.Contains(t, server.Volumes, composeVolume{Type: "bind", Source: "/var/run/docker.sock", Target: "/var/run/docker.sock"})
	require.Len(t, server.GroupAdd, 1)
	require.Contains(t, server.GroupAdd[0], "${DOCKER_GID:?")

	base := composeEnvironment(t)
	for _, name := range []string{"DOCKER_BINARY", "DOCKER_ENGINE_API", "RUNS_AT_ONCE", "SANDBOX_CPUS", "SANDBOX_MEMORY_MEBIBYTES", "SANDBOX_PROCESSES", "SANDBOX_TMPFS_MEBIBYTES"} {
		require.Equal(t, base[name], server.Environment[name], "M1's %s as compose.yaml passes it", name)
	}
	services, _ := readCompose(t)
	for _, volume := range services["server"].Volumes {
		var mount composeVolume
		require.NoError(t, volume.Decode(&mount))
		require.NotEqual(t, "/var/run/docker.sock", mount.Source, "compose.yaml's server has no socket (W8g-1)")
	}
}
