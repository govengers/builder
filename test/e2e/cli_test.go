//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	gitclient "github.com/govengers/builder/internal/client/git"
	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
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
	// Shown with a failed test only: with --json the reason of an exit 4 is the error event on
	// standard output (docs/cli.md), which an assertion's message on standard error would miss.
	t.Logf("builder %s: %v\nstandard output:\n%s\nstandard error:\n%s", strings.Join(arguments, " "), err, stdout.String(), stderr.String())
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

// pushBytes is how many bytes the push of the run sent, as the server's wide event of its
// receive-pack recorded them.
func (b *builder) pushBytes(t *testing.T, run string) float64 {
	t.Helper()
	for _, event := range b.events.all() {
		git, isGit := event["git"].(map[string]any)
		runFields, isRun := event["run"].(map[string]any)
		if isGit && isRun && runFields["id"] == run && git["push"] == "accepted" {
			if sent, found := git["request_bytes"].(float64); found {
				return sent
			}
		}
	}
	t.Fatalf("no accepted push of run %s", run)
	return 0
}

// The acceptance of milestone M1 (docs/plan.md): the real CLI against the real server, a
// working tree with an untracked file judged green and red with the verdict as its exit code,
// a changed tree pushed onto the base of the first, a log followed again from an offset, an
// errored run (exit 2) and a cancelled one (exit 3).
func TestTheCLIJudgesAWorkingTreeEndToEnd(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		// The snapshot's files, compared with what the test wrote: the untracked one's content in
		// the recipe, a tracked one's first line in the log.
		recipe("check", 60, "sh", "-c", `test -f go.mod && test "$(cat untracked.txt)" = "part of the snapshot" && echo first line && head -n 1 package7/file.txt`),
		recipe("fail", 60, "sh", "-c", "echo FAIL: TestSomething; exit 3"),
		recipe("long", 600, "sh", "-c", "echo started; sleep 60"),
	}}, nil)
	require.NoError(t, err)
	_, err = admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "broken", Image: "example.com/missing:1", Recipes: []api.Recipe{
		recipe("check", 60, "true"),
	}}, nil)
	require.NoError(t, err)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	for index := range 40 {
		checkout.Write(fmt.Sprintf("package%d/file.txt", index), strings.Repeat(fmt.Sprintf("%d-%x\n", index, sha256.Sum256([]byte{byte(index)})), 256))
	}
	tracked := strings.Repeat(fmt.Sprintf("%d-%x\n", 7, sha256.Sum256([]byte{7})), 256)
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "start")
	checkout.Write("untracked.txt", "part of the snapshot\n")
	headBefore, indexBefore := checkout.Git("rev-parse", "HEAD"), checkout.Git("ls-files", "--stage")

	code, events, stderr := server.cli(t, checkout.Directory, "run", "check", "--json")
	require.Equal(t, 0, code, "green, the untracked file's content included: %s", stderr)
	first := runOf(t, events)
	code, stdout, _ := server.cli(t, checkout.Directory, "log", first)
	require.Equal(t, 0, code)
	require.Equal(t, "first line\n"+strings.SplitN(tracked, "\n", 2)[0]+"\n", stdout, "the tracked file's content as committed")
	require.Equal(t, headBefore, checkout.Git("rev-parse", "HEAD"), "the caller's HEAD is untouched (B67)")
	require.Equal(t, indexBefore, checkout.Git("ls-files", "--stage"), "the caller's index is untouched (B67)")
	require.Contains(t, checkout.Git("status", "--porcelain"), "?? untracked.txt", "the untracked file stays untracked")

	code, stdout, stderr = server.cli(t, checkout.Directory, "run", "fail")
	require.Equal(t, 1, code, "red: %s", stderr)
	require.Contains(t, stdout, "FAIL: TestSomething")

	// A changed tree goes onto the base of the first run: the pushed commit's parent is P(T1),
	// and the pack carries the change, not the tree (B67, B68).
	checkout.Write("package7/file.txt", "changed\n")
	code, events, stderr = server.cli(t, checkout.Directory, "run", "check", "--json")
	require.Equal(t, 0, code, stderr)
	second := runOf(t, events)
	require.Equal(t, headBefore, checkout.Git("rev-parse", "HEAD"), "HEAD untouched after the modified push too")
	require.Equal(t, indexBefore, checkout.Git("ls-files", "--stage"), "the index untouched after the modified push too")
	firstRun, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: uuid.MustParse(first)})
	require.NoError(t, err)
	secondRun, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: uuid.MustParse(second)})
	require.NoError(t, err)
	baseOfFirst := hashCommit(t, checkout, gitclient.BaseCommit(*firstRun.Tree))
	project, err := admin.GetProjectsItem(t.Context(), apiclient.ProjectsItemParameters{Name: "builder"})
	require.NoError(t, err)
	repository := filepath.Join(server.data, "git", project.ID.String()+".git")
	pushed, err := exec.CommandContext(t.Context(), "git", "--git-dir", repository, "cat-file", "-p", *secondRun.Commit).Output()
	require.NoError(t, err, "the server holds the pushed commit")
	require.Contains(t, string(pushed), "\nparent "+baseOfFirst+"\n", "the snapshot sits on the base of the first run")
	require.Less(t, server.pushBytes(t, second), server.pushBytes(t, first)/10, "the second push sends the change")

	code, stdout, stderr = server.cli(t, checkout.Directory, "log", second, "--offset", strconv.Itoa(len("first line\n")))
	require.Equal(t, 0, code, "the log of an ended run re-attaches with its verdict: %s", stderr)
	require.Equal(t, "changed\n", stdout, "from the offset on: the modified file's content, not the committed one")

	code, _, stderr = server.cli(t, checkout.Directory, "run", "check", "--project", "broken")
	require.Equal(t, 2, code, "a missing image is errored: %s", stderr)

	require.Equal(t, 3, server.cancelWhileRunning(t, checkout.Directory), "a run cancelled while it runs")
}

// hashCommit is the id of a commit object's bytes, written nowhere.
func hashCommit(t *testing.T, checkout *testapplication.Checkout, content []byte) string {
	t.Helper()
	command := exec.CommandContext(t.Context(), "git", "-C", checkout.Directory, "hash-object", "-t", "commit", "--stdin")
	command.Stdin = bytes.NewReader(content)
	output, err := command.Output()
	require.NoError(t, err)
	return strings.TrimSpace(string(output))
}

// cancelWhileRunning runs `builder run long --json`, cancels the run through the API once its
// command printed, and answers the CLI's exit code.
func (b *builder) cancelWhileRunning(t *testing.T, checkout string) int {
	t.Helper()
	command := exec.CommandContext(t.Context(), os.Getenv("E2E_CLI"), "run", "long", "--json") //nolint:gosec // G204: the binary the recipe built
	command.Dir = checkout
	command.Env = append(os.Environ(), "BUILDER_URL="+b.serverURL, "BUILDER_API_KEY="+adminKey, "BUILDER_PROJECT=builder",
		"XDG_CONFIG_HOME="+t.TempDir(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
	output, err := command.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, command.Start())
	lines := bufio.NewScanner(output)
	run := ""
	for lines.Scan() {
		var event struct {
			Event string `json:"event"`
			Run   string `json:"run"`
			Text  string `json:"text"`
		}
		require.NoError(t, json.Unmarshal(lines.Bytes(), &event))
		if event.Event == "requested" {
			run = event.Run
		}
		if event.Event == "log" && event.Text == "started" {
			_, err := b.client(t, adminKey).CancelRun(t.Context(), apiclient.CancelRunParameters{ID: uuid.MustParse(run)}, nil)
			require.NoError(t, err)
		}
	}
	err = command.Wait()
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		return exitError.ExitCode()
	}
	require.NoError(t, err)
	return 0
}

// A run with --ref takes the same intake as a pushed run (B92): the request only inserts it
// waiting, the intake counts the commit's tree after the request and queues it, or ends it
// errored over the bounds; the CLI follows either to its verdict.
func TestTheCLIRunsACommitWithRefEndToEnd(t *testing.T) {
	t.Parallel()
	server := start(t, "WORKSPACE_MAXIMUM_FILES=2")
	admin := server.client(t, adminKey)
	created, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", "test -f go.mod"),
	}}, nil)
	require.NoError(t, err)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "within")
	within := checkout.Git("rev-parse", "HEAD")
	code, _, stderr := server.cli(t, checkout.Directory, "run", "check")
	require.Equal(t, 0, code, "a pushed run creates the project's repository: %s", stderr)
	checkout.Write("a.txt", "a")
	checkout.Write("b.txt", "b")
	checkout.Git("add", "-A")
	checkout.Git("commit", "--quiet", "-m", "over")
	over := checkout.Git("rev-parse", "HEAD")
	// the commits on the project's origin, as a fetch of the origin would leave them (B69)
	repository := filepath.Join(server.data, "git", created.ID.String()+".git")
	checkout.Git("push", "--quiet", repository, within+":refs/bases/within", over+":refs/bases/over")

	code, events, stderr := server.cli(t, checkout.Directory, "run", "check", "--ref", within, "--json")
	require.Equal(t, 0, code, "green: %s", stderr)
	require.Contains(t, events, `"state":"waiting"`, "the request only inserted the run")
	run, err := admin.GetRunsItem(t.Context(), apiclient.RunsItemParameters{ID: uuid.MustParse(runOf(t, events))})
	require.NoError(t, err)
	require.Equal(t, api.VerdictGreen, *run.Verdict)
	require.NotNil(t, run.Tree, "its intake stored its tree")

	code, stdout, stderr := server.cli(t, checkout.Directory, "run", "check", "--ref", over)
	require.Equal(t, 2, code, "errored at its intake: %s %s", stdout, stderr)
	require.Contains(t, stdout+stderr, "more than 2 files")
}
