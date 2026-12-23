package testprocess_test

import (
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/testprocess"
)

func TestAWrittenExecutableRuns(t *testing.T) {
	t.Parallel()
	program := filepath.Join(t.TempDir(), "made", "program")
	testprocess.WriteExecutable(t, program, "#!/bin/sh\necho ran\n")

	output, err := exec.CommandContext(t.Context(), program).Output()

	require.NoError(t, err)
	require.Equal(t, "ran\n", string(output))
}
