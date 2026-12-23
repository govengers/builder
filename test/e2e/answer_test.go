//go:build e2e

package e2e

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/pkg/api"
	"github.com/govengers/builder/pkg/apiclient"
)

// endOf is the end event of `builder run --json`'s events.
func endOf(t *testing.T, events string) map[string]any {
	t.Helper()
	lines := bufio.NewScanner(strings.NewReader(events))
	for lines.Scan() {
		var event map[string]any
		if json.Unmarshal(lines.Bytes(), &event) == nil && event["event"] == "end" {
			return event
		}
	}
	t.Fatalf("no end event in %q", events)
	return nil
}

// executions counts the commands the fake runtime ran: each recipe appends a line to the file.
func executions(t *testing.T, path string) int {
	t.Helper()
	content, err := os.ReadFile(path) //nolint:gosec // G304: the test's own file
	if os.IsNotExist(err) {
		return 0
	}
	require.NoError(t, err)
	return strings.Count(string(content), "\n")
}

// The acceptance of W5a (design B74): the real CLI against the real server, whose fake runtime
// runs each sandbox's command as a process that leaves a line in a file, so a run that started
// no sandbox leaves none.
func TestARunIsAnsweredFromTheRecordEndToEnd(t *testing.T) {
	t.Parallel()
	server := start(t)
	admin := server.client(t, adminKey)
	ran := filepath.Join(t.TempDir(), "executions")
	record := `echo ran >> "` + ran + `"; `
	_, err := admin.CreateProject(t.Context(), api.CreateProjectRequest{Name: "builder", Image: "example.com/sandbox:1", Recipes: []api.Recipe{
		recipe("check", 60, "sh", "-c", record+"echo checked"),
		recipe("fail", 60, "sh", "-c", record+"echo FAIL; exit 1"),
		{Name: "all", Command: []string{"sh", "-c", record + "echo everything"}, TimeoutSeconds: 60, Kind: api.RecipeKindFull},
	}}, nil)
	require.NoError(t, err)
	checkout := testapplication.NewCheckout(t)
	checkout.Write("go.mod", "module example.com/builder\n")

	code, events, stderr := server.cli(t, checkout.Directory, "run", "check", "--json")
	require.Equal(t, 0, code, stderr)
	source := runOf(t, events)
	require.Equal(t, false, endOf(t, events)["replayed"])
	require.Equal(t, 1, executions(t, ran))

	// The same tree again: answered, no sandbox.
	began := time.Now()
	code, events, stderr = server.cli(t, checkout.Directory, "run", "check", "--json")
	took := time.Since(began)
	require.Equal(t, 0, code, stderr)
	answered := runOf(t, events)
	end := endOf(t, events)
	require.Equal(t, true, end["replayed"])
	require.Equal(t, source, end["sourceRun"])
	require.NotNil(t, end["savedSeconds"])
	require.Equal(t, 1, executions(t, ran), "the answered run started no sandbox")
	t.Logf("an answered builder run took %s", took)

	code, _, stderr = server.cli(t, checkout.Directory, "run", "check")
	require.Equal(t, 0, code)
	require.Contains(t, stderr, "answered from run "+source, "the summary names the source")
	require.Contains(t, stderr, "  saved ", "and the time it saved")
	code, stdout, _ := server.cli(t, checkout.Directory, "log", answered)
	require.Equal(t, 0, code)
	require.Contains(t, stdout, "answered from run "+source)
	require.Contains(t, stdout, "builder log --source "+answered)
	code, stdout, _ = server.cli(t, checkout.Directory, "log", "--source", answered)
	require.Equal(t, 0, code)
	require.Equal(t, "checked\n", stdout, "the source's own log")

	// Two identical runs at once: both answered, neither executed. --no-supersede, or the newer
	// one of this worktree would cancel the older while it waits.
	var racing sync.WaitGroup
	raced := make([]string, 2)
	for index := range raced {
		racing.Go(func() {
			_, raced[index], _ = server.cli(t, checkout.Directory, "run", "check", "--no-supersede", "--json")
		})
	}
	racing.Wait()
	for _, events := range raced {
		require.Equal(t, source, endOf(t, events)["sourceRun"])
	}
	require.Equal(t, 1, executions(t, ran))

	code, events, _ = server.cli(t, checkout.Directory, "run", "check", "--fresh", "--json")
	require.Equal(t, 0, code)
	require.Equal(t, false, endOf(t, events)["replayed"], "--fresh executes")
	require.Equal(t, 2, executions(t, ran))

	for range 2 {
		code, events, _ = server.cli(t, checkout.Directory, "run", "all", "--json")
		require.Equal(t, 0, code)
		require.Equal(t, false, endOf(t, events)["replayed"], "a full recipe always executes")
	}
	for range 2 {
		code, events, _ = server.cli(t, checkout.Directory, "run", "fail", "--json")
		require.Equal(t, 1, code, "a red run never answers")
		require.Equal(t, false, endOf(t, events)["replayed"])
	}
	require.Equal(t, 6, executions(t, ran))

	checkout.Write("go.mod", "module example.com/changed\n")
	code, events, _ = server.cli(t, checkout.Directory, "run", "check", "--json")
	require.Equal(t, 0, code)
	require.Equal(t, false, endOf(t, events)["replayed"], "a changed tree executes")
	require.Equal(t, 7, executions(t, ran))

	// Another image: its digest is another, so the record has no answer.
	_, err = admin.UpdateProject(t.Context(), apiclient.UpdateProjectParameters{Name: "builder"}, api.UpdateProjectRequest{Image: new("example.com/sandbox:2")}, nil)
	require.NoError(t, err)
	code, events, _ = server.cli(t, checkout.Directory, "run", "check", "--json")
	require.Equal(t, 0, code)
	require.Equal(t, false, endOf(t, events)["replayed"], "another image digest executes")
	require.Equal(t, 8, executions(t, ran))
}
