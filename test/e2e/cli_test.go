//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
)

// cli runs the built `builder` binary (E2E_CLI) in the checkout against the server, as a person
// or an agent does, and answers its exit code, standard output and standard error.
func (b *builder) cli(t *testing.T, checkout string, arguments ...string) (int, string, string) {
	t.Helper()
	binary := os.Getenv("E2E_CLI")
	require.NotEmpty(t, binary, "E2E_CLI names the CLI binary: just test-e2e")
	command := exec.CommandContext(t.Context(), binary, arguments...) //nolint:gosec // G204: the binary the recipe built
	command.Dir = checkout
	command.Env = append(os.Environ(), "BUILDER_URL="+b.serverURL, "BUILDER_API_KEY="+adminKey, "BUILDER_PROJECT=builder",
		"XDG_CONFIG_HOME="+t.TempDir(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	err := command.Run()
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return exitError.ExitCode(), stdout.String(), stderr.String()
	}
	require.NoError(t, err)
	return 0, stdout.String(), stderr.String()
}

// runOf is the run id of `builder run --json`'s events.
func runOf(t *testing.T, events string) string {
	t.Helper()
	lines := bufio.NewScanner(strings.NewReader(events))
	for lines.Scan() {
		var event struct {
			Event string `json:"event"`
			Run   string `json:"run"`
		}
		if json.Unmarshal(lines.Bytes(), &event) == nil && event.Event == "requested" {
			return event.Run
		}
	}
	t.Fatalf("no requested event in %q", events)
	return ""
}

// The acceptance of milestone M1 (docs/plan.md): the real CLI against the real server, a
// working tree judged green and red with the verdict as its exit code, and a log followed again
// from an offset.
func TestTheCLIJudgesAWorkingTreeEndToEnd(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "test -f go.mod && echo first line && echo second line"),
		recipe("fail", 60, "sh", "-c", "echo FAIL: TestSomething; exit 3"),
	}}, nil)
	require.NoError(t, err)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	checkout.Git("add", "go.mod")
	checkout.Git("commit", "--quiet", "-m", "start")
	checkout.Write("untracked.txt", "part of the snapshot\n")

	code, stdout, stderr := server.cli(t, checkout.Directory, "run", "check")
	require.Equal(t, 0, code, "green: %s", stderr)
	require.Equal(t, "first line\nsecond line\n", stdout, "the log on standard output")

	code, stdout, stderr = server.cli(t, checkout.Directory, "run", "fail")
	require.Equal(t, 1, code, "red: %s", stderr)
	require.Contains(t, stdout, "FAIL: TestSomething")

	code, events, stderr := server.cli(t, checkout.Directory, "run", "check", "--json")
	require.Equal(t, 0, code, stderr)
	run := runOf(t, events)
	code, stdout, stderr = server.cli(t, checkout.Directory, "log", run, "--offset", strconv.Itoa(len("first line\n")))
	require.Equal(t, 0, code, "the log of an ended run re-attaches with its verdict: %s", stderr)
	require.Equal(t, "second line\n", stdout, "from the offset on")
}
