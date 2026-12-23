package build

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testprocess"
	"github.com/govengers/builder/internal/units"
)

// A stopped build leaves the times of what it did and no report: its cut compiles are no failures.
func TestAStoppedBuildLeavesItsTimesAndNoReport(t *testing.T) {
	t.Parallel()
	directory, outputs := t.TempDir(), t.TempDir()
	toolchain := filepath.Join(directory, "go")
	// lists two packages, compiles the first at once and never ends the second
	testprocess.WriteExecutable(t, toolchain, `#!/bin/sh
for last; do :; done
[ "$1" = list ] && { echo '{"ImportPath":"example.com/m/a","Match":["./a"]}{"ImportPath":"example.com/m/b","Match":["./b"]}'; exit 0; }
[ "$last" = ./b ] && exec sleep 60
exit 0
`)
	plan := filepath.Join(directory, "plan.json")
	require.NoError(t, os.WriteFile(plan, []byte(`{"patterns":["./..."],"tags":[],"race":false,"candidates":["a","b"]}`), 0o600))
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()

	err := Run(ctx, Options{Workspace: directory, Plan: plan, Outputs: outputs, Go: toolchain})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoFileExists(t, filepath.Join(outputs, units.ReportName))
	times, err := os.ReadFile(filepath.Join(outputs, units.StepsName)) //nolint:gosec // G304: the test's own directory
	require.NoError(t, err)
	var steps units.BuildSteps
	require.NoError(t, json.Unmarshal(times, &steps))
	require.NotNil(t, steps.List)
	require.Greater(t, *steps.Compile, time.Second, "up to the stop")
}
