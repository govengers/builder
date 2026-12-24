package service_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testapplication"
	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/pkg/api"
)

// gitProcessesOfAPush is what a server without standbys starts for one push over HTTP: the
// advertisement, receive-pack and the taking, counted the same before there were standbys. A change
// that adds one is paid by every push.
const gitProcessesOfAPush = 11

// Without standbys a push starts as many git processes as it did before there were any (B167).
func TestAPushWithoutStandbysStartsNoMoreGitProcesses(t *testing.T) {
	t.Parallel()
	started := filepath.Join(t.TempDir(), "started")
	program := filepath.Join(t.TempDir(), "git")
	testprocess.WriteExecutable(t, program, "#!/bin/sh\necho \"$*\" >> "+started+"\nexec git \"$@\"\n")
	application := testapplication.NewWithExecution(t, postgres, testapplication.ExecutionOptions{Idle: true, GitProgram: program})
	project(t, application)
	caller := testapplication.NewCheckout(t)
	caller.Write("main.go", "package main\n")
	caller.Git("add", "-A")
	commit := caller.Git("commit-tree", "-m", "snapshot", caller.Git("write-tree"))
	requested, err := application.Client(t, testapplication.AdminKey).RequestRun(t.Context(), api.RequestRunRequest{Project: "builder", Recipe: "check"}, nil)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(started, nil, 0o600))

	output, err := caller.Push(application.Server.URL+"/git/builder.git", requested.ID.String(), *requested.PushToken, commit+":"+requested.RefName)

	require.NoError(t, err, output)
	calls, err := os.ReadFile(filepath.Clean(started))
	require.NoError(t, err)
	lines := strings.Split(strings.TrimSpace(string(calls)), "\n")
	require.Len(t, lines, gitProcessesOfAPush, string(calls))
}
