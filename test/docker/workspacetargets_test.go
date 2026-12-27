//go:build docker

package docker

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	agentexecute "github.com/govengers/builder/internal/agent/execute"
	"github.com/govengers/builder/internal/model"
)

// An image's working directory below the workspace is not made: a sandbox is created in the
// workspace. A link from a mount target into it does make the runtime create directories there, as
// root: the release removes all else and keeps what the agent's user cannot remove, and the
// sandbox holds nothing (B86, B90).
func TestAnImagesDirectoriesInTheWorkspaceHoldNoSandbox(t *testing.T) {
	t.Parallel()
	side := newAgentSide(t, false)
	tag := "builder-test/workspace-targets-" + uuid.NewString()[:8] + ":1"
	build := exec.CommandContext(t.Context(), "docker", "build", "--quiet", "--label", "builder.test=1", "--tag", tag, "-")
	build.Stdin = strings.NewReader("FROM " + image + "\nRUN ln -s /workspace/linked /cache\nWORKDIR /workspace/app/src\n")
	built, err := build.CombinedOutput()
	require.NoError(t, err, string(built))
	t.Cleanup(func() { _ = exec.CommandContext(context.Background(), "docker", "rmi", "--force", tag).Run() })
	id, err := side.engine.Digest(t.Context(), tag)
	require.NoError(t, err)
	assignment := agentexecute.Assignment{
		ID: uuid.New(), Fence: 1, Project: uuid.New(), Sandbox: uuid.New(), Image: id, Timeout: time.Minute,
		Limits:  agentexecute.Limits{CPUs: 1, Memory: 256 << 20, Processes: 128},
		Command: []string{"sh", "-c", "pwd; ls /workspace; echo x > /workspace/job-file"},
	}
	sandboxes := filepath.Join(side.data, "agent", "sandboxes")
	directory := filepath.Join(sandboxes, assignment.Sandbox.String())
	t.Cleanup(func() { // root's directories: only root removes them, and the test's own directory must go
		command := exec.CommandContext(context.Background(), "docker", "run", "--rm", "--user", "0:0", "--network", "none",
			"--volume", sandboxes+":/sandboxes", image, "rm", "-rf", "/sandboxes/"+assignment.Sandbox.String())
		if output, err := command.CombinedOutput(); err != nil {
			t.Logf("remove %s: %v: %s", directory, err, output)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	result := side.executor.Execute(ctx, assignment)

	require.Equal(t, model.VerdictGreen, result.Outcome.Verdict, result.Outcome.Summary)
	output, err := os.ReadFile(filepath.Join(side.data, "agent", "runs", assignment.ID.String(), "log"))
	require.NoError(t, err)
	require.Equal(t, "/workspace\nlinked\ntree.txt\n", string(output), "no app: the image's working directory is not made")
	require.NoError(t, result.Release(ctx))
	if os.Geteuid() == 0 { // a suite run as root removes what root owns, as no agent does
		require.NoDirExists(t, directory)
		return
	}
	require.Equal(t, 1, side.executor.Unremovable())
	workspace, err := os.ReadDir(filepath.Join(directory, "workspace"))
	require.NoError(t, err)
	require.Len(t, workspace, 1, "the job's file and the tree are gone")
	require.Equal(t, "linked", workspace[0].Name())
}
